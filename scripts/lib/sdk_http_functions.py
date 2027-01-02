"""The SDK function of every HTTP endpoint, and what shows that it is there.

The endpoints come from the machine: the `http` map inside
docs/developer/session-runtime-transactions.html (the source of the master
document's "HTTP variant" rows), compared with contracts/http-endpoints.json.
The only hand-written part is FUNCTIONS: which SDK function answers an
endpoint, under the same name and parameters in every language. EXCLUDED
names the endpoints that get no function, each with its reason.

`table_problems` fails on an endpoint without an entry, an entry without an
endpoint, a function id used twice, a route of the inventory that no row
covers, or a stale docs/developer/sdk-http-parity.json, docs/SDK.md or
docs/developer/sdk-http-functions.md. scripts/lib/sdk_parity.py adds one
row for each new function to the installed SDK table, so a function that a
package lacks, or that no installed test calls, fails scripts/check-gate-6-sdks.py.
"""
import json
import re
from pathlib import Path

O, M = 'options: RequestOptions', 'options: MutationOptions'
APP, CAN, ADM, REC, ENR = 'application', 'canonical', 'administration', 'record', 'enrollment'
ALL = 'rust node python browser'
BACK = 'rust node python'
NOBROWSER = 'browser: no. Decision 016 keeps administrative clients in a trusted backend (parity table row "trusted administration").'


def f(id, group, name, rust, params, result, wave, via=APP, surfaces=ALL, old='', note='', have=''):
    return dict(id=id, group=group, name=name, rust=rust, params=params, result=result, wave=wave, via=via,
                surfaces=surfaces, old=old, note=note, have=have)


def have(id, name, rust, via=CAN, surfaces=ALL, note=''):
    return f(id, 'existing', name, rust, '(unchanged)', '(unchanged)', 0, via, surfaces, note=note, have='yes')


OP = 'executeNamedApplicationOperation/'
CMD = 'canonicalCommand/'
PROVISION = have('administration.provision', 'AdministrativeClient.provision', 'AdministrativeClient::provision', ADM, BACK, NOBROWSER)
FILES = 'Conversation.files.'
BUSY = ('The server checks one file for a tenant at a time: a read that arrives while another file of the tenant is being checked or read is answered `capacity-exceeded`, "Artifact verification capacity is occupied; retry the original request". '
        'Nothing is lost; the caller repeats the same call, the SDK does not. The SDK reports it as the public problem with code `capacity-exceeded`, category `capacity`, reason `capacity_exceeded`.')
TOO_LARGE = "No SDK has a size limit of its own for a file chunk below the server's hard maximum of 1 MiB (`crates/connect-server/src/config.rs:238`). The server's real bound is configured (`limits.artifact_chunk_bytes`) and a client cannot know it, so a chunk of up to 1 MiB is sent and the server's refusal is what the application sees; only a chunk above 1 MiB is refused before anything is sent (`validation`, not submitted). A request the listener cuts off for its size, also when the answer is a bare 413 without a problem object, is reported in all four SDKs as the public problem code 413, category `validation`, reason `request_too_large` (row 413 of `contracts/fixtures/problem-status-kinds.json`; the server codes `request-too-large` and `payload-too-large` both map to it, `canonical_http.rs:55-56`), kind `validation`, certainty `refused` for a changing call (every upload and append is one) and `read-only` for a read. No SDK invents another word for it, and none repeats the request."
# The test of that answer forces it: it never starts reads together and hopes.
BUSY_TEST = '{surface}_sdk_file_read_is_refused_while_a_file_check_is_held'
BUSY_HOOK = 'set_artifact_verification_hook_for_test'
BUSY_FORCED = ('The test forces the answer (`' + BUSY_TEST.format(surface='<rust|node|python|browser>') + '`, in the test program of the language). '
               'The Rust test code that started the server holds the tenant\'s one file check: it begins a second file in the same tenant, appends it in two pieces, sets `server.store.' + BUSY_HOOK + '` '
               '(it exists; no server change) to block on that file\'s id, starts the finish of that file and waits until the hook was entered. '
               'Only then the SDK function under test reads the first file once: the call must fail after one request with the server\'s public problem unchanged (code `capacity-exceeded`, category `capacity`, reason `capacity_exceeded`; the SDK\'s error carries these three and no message text, as for every existing call). '
               'The test code then releases the hook, waits for the held finish to answer `ready`, takes the hook away and lets the same SDK call be repeated: it returns the right bytes. '
               'An installed consumer reports the refusal as one line on its standard output and repeats the call after one line on its standard input; nothing in the test sleeps or repeats until it works.')
FUNCTIONS = {
    # ---- files
    OP + 'artifact_begin': f('file.begin', 'files', FILES + 'begin', 'Conversation::begin_file',
        f'input: {{name: string, mediaType: string, size: integer, sha256: string, to: MessageAudience, expiresAt?: integer}}, {M}', 'Artifact', 1, old='artifact_begin'),
    OP + 'artifact_append': f('file.append', 'files', FILES + 'append', 'Conversation::append_file',
        f'fileId: string, offset: integer, data: bytes (at most 32 KiB; the SDK encodes base64), {M}', 'Artifact', 1, old='artifact_append'),
    OP + 'artifact_finish': f('file.finish', 'files', FILES + 'finish', 'Conversation::finish_file', f'fileId: string, {M}', 'Artifact', 1, old='artifact_finish'),
    OP + 'artifact_get': f('file.read', 'files', FILES + 'read', 'Conversation::read_file', f'fileId: string, offset: integer, limit: integer, {O}', 'ArtifactChunk', 1, old='artifact_get', note=BUSY),
    OP + 'artifact_inspect': f('file.inspect', 'files', FILES + 'inspect', 'Conversation::inspect_file', f'fileId: string, {O}', 'Artifact', 1, old='artifact_inspect'),
    OP + 'artifact_upload_link': f('file.upload-link.issue', 'files', FILES + 'issueUploadLink', 'Conversation::issue_file_upload_link', f'fileId: string, expiresIn: integer (seconds), {O}', 'ArtifactLink', 1, old='artifact_upload_link'),
    OP + 'artifact_download_link': f('file.download-link.issue', 'files', FILES + 'issueDownloadLink', 'Conversation::issue_file_download_link', f'fileId: string, messageId: string, expiresIn: integer (seconds), {O}', 'ArtifactLink', 1, old='artifact_download_link'),
    OP + 'artifact_link_get': f('file.link.read', 'files', FILES + 'readByLink', 'Conversation::read_file_by_link', f'fileId: string, link: string, offset: integer, limit: integer, {O}', 'ArtifactChunk', 1, old='artifact_link_get',
        note=BUSY + ' ' + 'The link is a secret: never in an error text or a log line.'),
    OP + 'artifact_link_append': f('file.link.append', 'files', FILES + 'appendByLink', 'Conversation::append_file_by_link', f'fileId: string, link: string, offset: integer, data: bytes, {M}', 'Artifact', 1, old='artifact_link_append',
        note='The link is a secret: never in an error text or a log line.'),
    OP + 'artifact_delete': f('file.delete', 'files', FILES + 'delete', 'Conversation::delete_file', f'fileId: string, {M}', 'Artifact', 1, old='artifact_delete'),
    'downloadArtifactBytes/artifact_get': f('file.download', 'files', FILES + 'download', 'Conversation::download_file', f'fileId: string, offset: integer, limit: integer, {O}', 'ArtifactChunk (raw bytes)', 1, old='HttpClient.download_artifact_chunk',
        note=BUSY + ' ' + 'Byte route, not /v1/operations. Same bounds as the old HttpClient method.'),
    'appendArtifactBytes/artifact_append': f('file.upload', 'files', FILES + 'upload', 'Conversation::upload_file', f'fileId: string, offset: integer, data: bytes, {M}', 'Artifact', 1, old='HttpClient.upload_artifact_chunk',
        note='Byte route. The operation id travels as the request_id query value, as the old HttpClient method sends it.'),
    'downloadAttachmentLinkBytes/artifact_link_get': f('file.link.download', 'files', FILES + 'downloadByLink', 'Conversation::download_file_by_link', f'link: ArtifactLink, offset: integer, limit: integer, {O}', 'ArtifactChunk (raw bytes)', 1,
        note=BUSY + ' ' + 'Byte route whose address carries the link token by the server\'s design (no sign-in token). The reviewer accepts that; the SDK must never write the address of a link into a log or an error text.'),
    'uploadAttachmentLinkBytes/artifact_link_append': f('file.link.upload', 'files', FILES + 'uploadByLink', 'Conversation::upload_file_by_link', f'link: ArtifactLink, offset: integer, data: bytes, {M}', 'Artifact', 1,
        note='As file.link.download.'),
    # ---- tasks
    OP + 'task': f('task.command', 'tasks', 'Client.tasks.command', 'Client::task', f'command: TaskCommand (the typed union of connect-task/1; it carries its own request id), {O}', 'TaskOutcome', 1, old='task, negotiate_task, negotiate_tasks',
        note='Decision 4: no negotiate function and no local guard. Every call sends the connect-task/1 marker and the server refuses by itself if it lacks the profile. The old negotiate_task is this function with a `get` command; the old negotiate_tasks is directory.capabilities.'),
    # ---- inbox
    OP + 'inbox': f('inbox.read', 'inbox', 'Client.inbox.read', 'Client::read_inbox', f'input: {{cursor?: string, limit: integer, waitMs: integer (0 to 5000)}}, {O}', 'InboxPage {events, cursor}', 1, old='inbox',
        note='One request. The wait is held by the server; the SDK does not loop. waitMs must be below the options timeout, else validation error before sending.'),
    # ---- availability
    OP + 'availability_set': f('availability.set', 'availability', 'Client.availability.set', 'Client::set_availability', f'input: {{state: AvailabilityState, preferredRoute?: string, expiresAt: integer}}, {M}', 'Availability', 1, old='availability_set'),
    OP + 'availability_get': f('availability.get', 'availability', 'Client.availability.get', 'Client::availability', f'identityId: string, {O}', 'Availability', 1, old='availability_get'),
    # ---- contact pairing
    OP + 'contact_pairing_start': f('contact.pairing.start', 'contacts', 'Client.contacts.startPairing', 'Client::start_contact_pairing', f'peerIdentityId: string, expiresAt: integer, {M}', 'ContactPairing', 1, old='contact_pairing_start',
        note='The answer holds the one-use challenge: never logged.'),
    OP + 'contact_pairing_complete': f('contact.pairing.complete', 'contacts', 'Client.contacts.completePairing', 'Client::complete_contact_pairing', f'pairingId: string, challenge: string, {M}', 'ContactPairing', 1, old='contact_pairing_complete'),
    OP + 'contact_pairing_revoke': f('contact.pairing.revoke', 'contacts', 'Client.contacts.revokePairing', 'Client::revoke_contact_pairing', f'pairingId: string, {M}', 'ContactPairing', 1, old='contact_pairing_revoke'),
    OP + 'contact_state': f('contact.state', 'contacts', 'Client.contacts.state', 'Client::contact_state', f'peerIdentityId: string, {O}', 'ContactState', 1, old='contact_state'),
    # ---- context
    OP + 'context_view': f('context.view', 'context', 'Conversation.context.view', 'Conversation::context_view', f'limit: integer, {O}', 'ContextView', 1, old='context_view'),
    OP + 'context_deliveries': f('context.deliveries', 'context', 'Conversation.context.deliveries', 'Conversation::context_deliveries', f'input: {{before?: string, limit: integer}}, {O}', 'ContextDeliveryPage', 1, old='context_deliveries'),
    # ---- membership by invitation
    OP + 'membership.invite': f('membership.invite', 'membership', 'Conversation.membership.invite', 'Conversation::invite_member', f'input: {{identityId: string, kind: IdentityKind, role: string, expiresAt: integer}}, expectedRevision: integer, {M}', 'MembershipOutcome', 2, old='change_membership'),
    OP + 'membership.join': f('membership.join', 'membership', 'Conversation.membership.join', 'Conversation::join', f'invitationId: string, expectedRevision: integer, {M}', 'MembershipOutcome', 2, old='change_membership'),
    OP + 'membership.decline': f('membership.decline', 'membership', 'Conversation.membership.decline', 'Conversation::decline_invitation', f'invitationId: string, expectedRevision: integer, {M}', 'MembershipOutcome', 2, old='change_membership'),
    OP + 'membership.cancel_invitation': f('membership.invitation.cancel', 'membership', 'Conversation.membership.cancelInvitation', 'Conversation::cancel_member_invitation', f'invitationId: string, expectedRevision: integer, {M}', 'MembershipOutcome', 2, old='change_membership'),
    OP + 'membership.leave': f('membership.leave', 'membership', 'Conversation.membership.leave', 'Conversation::leave', f'expectedRevision: integer, {M}', 'MembershipOutcome', 2, old='change_membership'),
    OP + 'membership.share_history': f('membership.history.share', 'membership', 'Conversation.membership.shareHistory', 'Conversation::share_history', f'input: {{resources: ContentRef[], participants: string[], provenance: string}}, expectedRevision: integer, {M}', 'MembershipOutcome', 2, old='change_membership'),
    OP + 'membership.revoke_history_share': f('membership.history.revoke', 'membership', 'Conversation.membership.revokeHistoryShare', 'Conversation::revoke_history_share', f'sharingId: string, expectedRevision: integer, {M}', 'MembershipOutcome', 2, old='change_membership'),
    OP + 'membership_snapshot': f('membership.snapshot', 'membership', 'Conversation.membership.snapshot', 'Conversation::membership_snapshot', O, 'MembershipSnapshot', 2, old='membership_snapshot'),
    OP + 'membership_invitations': f('membership.invitations', 'membership', 'Client.membershipInvitations', 'Client::membership_invitations', f'input: {{after?: string, limit: integer}}, {O}', 'InvitationPage', 2, old='membership_invitations',
        note='Not Client.incomingInvitations, which is the live stream of Session invitations.'),
    # ---- receipts
    OP + 'message_receipts': have('message.receipts', 'Conversation.receipts', 'Conversation::receipts', APP,
        note='Already in all four clients. For the reviewer: today it follows pages inside one call (up to 256 requests), which condition 4 does not allow for new functions.'),
    OP + 'message_receipt.delivered': f('message.delivered', 'receipts', 'Conversation.reportDelivered', 'Conversation::report_delivered', f'messageId: string, {M}', 'ReceiptAcknowledgement', 2, old='message_receipt'),
    OP + 'receipt_preferences_get': f('receipt-preferences.get', 'receipts', 'Conversation.receiptPreferences.get', 'Conversation::receipt_preferences', O, 'ReceiptPreferences', 2, old='receipt_preferences'),
    OP + 'receipt_preferences_set': f('receipt-preferences.set', 'receipts', 'Conversation.receiptPreferences.set', 'Conversation::set_receipt_preferences', f'input: {{delivery: boolean, read: boolean}}, {M}', 'ReceiptPreferences', 2, old='set_receipt_preferences'),
    # ---- directory and status
    OP + 'health': f('directory.health', 'directory', 'Client.health', 'Client::health', O, 'Health', 2, old='health'),
    OP + 'resolve': f('directory.resolve', 'directory', 'Client.resolve', 'Client::resolve', f'address: string, {O}', 'Identity', 2, old='resolve'),
    OP + 'capabilities': f('directory.capabilities', 'directory', 'Client.capabilitiesOf', 'Client::capabilities_of', f'address: string, conversationId?: string, {O}', 'PeerCapabilities (protocol type Capabilities)', 2, old='capabilities, negotiate_tasks',
        note='Not Client.capabilities, which reports what this package can do.'),
    OP + 'browser_binding': f('directory.browser-binding', 'directory', 'Client.browserBinding', 'Client::browser_binding', f'input: {{conversationId?: string, sessionId?: string}}, {O}', 'BrowserBinding', 2, old='browser_binding'),
    OP + 'participant_route': f('participant.route', 'directory', 'Participant.route', 'Participant::route', f'input: {{purpose: RoutePurpose, direction: RouteDirection, media: RouteMedium[], transports: EndpointTransport[], preferredDeviceId?: string, failover: FailoverPolicy, reachability?: ReachabilityPolicy}}, {O}', 'ParticipantRoute', 2, old='participant_route (Rust only)',
        note='failover (none or other_available_device) has no default: the caller chooses, the SDK never does. reachability (require_fresh or allow_unknown) is left out of the request when absent, so the server\'s default applies.'),
    OP + 'provider_status': f('conversation.provider-status', 'directory', 'Conversation.providerStatus', 'Conversation::provider_status', O, 'ProviderStatus', 2, old='provider_status'),
    OP + 'session_observations': f('session.observations', 'directory', 'Session.observations', 'Session::observations', f'query: ObservationQuery, {O}', 'ObservationPage', 2, old='session_observations'),
    # ---- calls and phone legs
    OP + 'call_status': f('call.status', 'calls', 'Conversation.calls.status', 'Conversation::call_status', f'callId: string, {O}', 'Call', 2, old='call_status'),
    OP + 'call_release': f('call.release', 'calls', 'Conversation.calls.release', 'Conversation::release_call', f'callId: string, release: CopiedCallRelease, {M}', 'Call', 2, old='call_release',
        note='Operation.releaseLostCall stays: it is the canonical operation.reconcile, another endpoint.'),
    OP + 'sip_status': f('phone-leg.status', 'calls', 'Conversation.phoneLegs.status', 'Conversation::phone_leg_status', f'sipLegId: string, {O}', 'SipLeg', 2, old='sip_status'),
    OP + 'sip_release': f('phone-leg.release', 'calls', 'Conversation.phoneLegs.release', 'Conversation::release_phone_leg', f'sipLegId: string, release: CopiedCallRelease, {M}', 'SipLeg', 2, old='sip_release'),
    # ---- canonical commands over HTTP: the 28 and two new
    CMD + 'conversation.create': have('conversation.create', 'Client.conversations.create', 'Client::create_conversation'),
    CMD + 'conversation.list': f('conversation.list', 'conversations', 'Client.conversations.list', 'Client::list_conversations', f'query: {{filter: ListFilter, cursor?: string, limit?: integer}} (exactly the payload of conversation.list), {O}', 'ConversationListPage {conversations, next_cursor}: the page of the acknowledgement as it is', 2, CAN, old='list_conversations',
        note='A canonical command, POST /v2/commands over HTTP: in the SDK it travels like the 28 (signed connection; Node and Python through the helper\'s canonical path), one conversation.list for one call, one page. It works without the application part of the configuration. Rust: as CanonicalClient::list_conversations checks it today.'),
    CMD + 'conversation.get': have('conversation.snapshot', 'Conversation.refresh', 'Conversation::refresh'),
    CMD + 'conversation.close': have('conversation.close', 'Conversation.close', 'Conversation::close'),
    CMD + 'conversation.subscribe': have('events', 'Conversation.events', 'Conversation::events'),
    CMD + 'conversation.participant.add': have('participant.add', 'Conversation.participants.add', 'Conversation::add_participant'),
    CMD + 'conversation.participant.update': have('participant.update', 'Participant.update', 'Participant::update'),
    CMD + 'conversation.participant.remove': have('participant.remove', 'Participant.remove', 'Participant::remove'),
    CMD + 'message.send': have('message.private', 'Conversation.send', 'Conversation::send'),
    CMD + 'message.history': have('message.history', 'Conversation.history', 'Conversation::history'),
    CMD + 'message.read': have('message.read', 'Conversation.reportRead', 'Conversation::report_read'),
    CMD + 'operation.get': have('operation.status', 'Operation.status', 'Operation::status'),
    CMD + 'operation.cancel': have('operation.cancel', 'Operation.cancel', 'Operation::cancel'),
    CMD + 'operation.reconcile': have('operation.reconcile', 'Operation.reconcile', 'Operation::reconcile'),
    CMD + 'session.invite': have('session.invite', 'Conversation.sessions.invite', 'Conversation::invite'),
    CMD + 'session.accept': have('session.accept', 'Session.accept', 'Session::accept'),
    CMD + 'session.reject': have('session.reject', 'Session.reject', 'Session::reject'),
    CMD + 'session.cancel': have('session.cancel', 'Session.cancelInvitation', 'Session::cancel_invitation'),
    CMD + 'session.update': have('session.update', 'Session.update', 'Session::update'),
    CMD + 'session.end': have('session.end', 'Session.end', 'Session::end'),
    CMD + 'session.consult': have('session.consult', 'Session.consult', 'Session::consult'),
    CMD + 'session.consult.return': have('session.consult.return', 'ConsultationOperation.returnToRetained', 'Operation<ConsultationResult>::return_to_retained'),
    CMD + 'session.handoff': have('session.handoff', 'Session.handoff', 'Session::handoff'),
    CMD + 'connection.replace': have('connection.replace', 'Connection.replaceDevice', 'Connection::replace_device'),
    CMD + 'recording.vcon-fetch': f('recording.fetch', 'records', 'Session.recordings.fetch', 'Session::fetch_recording', f'selector: {{uuid?: string, url?: string, contentHash?: string}} (uuid or url is required), {O}', 'RecordingDelivery: the recording.vcon-fetched payload, either the record itself or a reference with delivery "url"', 3, CAN, old='CanonicalClient::fetch_record (Rust), which also downloads',
        note='Closed 23:10 UTC. On the Session handle: the command needs conversation and session scope. It travels on the signed connection like the 28 and works without the application part of the configuration. One request; a "url" delivery is fetched with record.download by the caller. Browser: an inline delivery works; a "url" delivery is told to the page as a typed refusal, because record.download is not offered there.'),
    # ---- records
    'downloadRecordReference/downloadRecordReference': f('record.download', 'records', 'Client.records.download', 'Client::download_record', f'reference: RecordingDelivery with delivery "url" (from recording.fetch), {O}', 'bytes with media type', 3, REC, BACK, old='CanonicalHttpClient::fetch_record (Rust)',
        note='Works without the application part: it reads from the record listener with the client\'s own sign-in. browser: not offered: the server refuses browser sign-ins on the record listener (record_https.rs:238, answered 401) and that listener sends no CORS headers. Separate record listener. Wrap the existing fetch_record. The token in the address is the server\'s design: never logged. A record is at most 16 MiB (the bound of fetch_record). Node and Python: the helper\'s answer line for this one verb may be 24 MiB (16 MiB as base64 and the envelope); every other verb keeps 2 MiB. The reference is an opaque handle that lives as long as the client that fetched it.'),
    'mutateRecord/redact': f('record.redact', 'records', 'AdministrativeClient.records.redact', 'AdministrativeClient::redact_record', f'recordId: string, input: the redact body of contracts/openapi-record-mutations.json, {M}', 'RecordMutationReceipt', 3, ADM, BACK, old='ApplicationClient::mutate_record (Rust)', note=NOBROWSER),
    'mutateRecord/delete': f('record.delete', 'records', 'AdministrativeClient.records.delete', 'AdministrativeClient::delete_record', f'recordId: string, input: the delete body of contracts/openapi-record-mutations.json, {M}', 'RecordMutationReceipt', 3, ADM, BACK, old='ApplicationClient::mutate_record (Rust)', note=NOBROWSER),
    # ---- trusted administration
    **{k: PROVISION for k in ('Participant/participant.provision', 'RevokeCredential/credential.revoke', 'RevokeDevice/device.revoke', 'RevokeEndpoint/endpoint.revoke',
                              'VerifyEndpoint/endpoint.verify', 'Identity/identity.provision', 'Endpoint/endpoint.provision', 'RecordReadRole/record-read-role.configure',
                              'RevokeIdentity/identity.revoke', 'SigningKey/signing-key.enroll', 'RevokeSigningKey/signing-key.revoke')},
    'issueScopedCredential/issueScopedCredential': f('credential.issue', 'administration', 'AdministrativeClient.credentials.issue', 'AdministrativeClient::issue_scoped_credential', f'input: the body of contracts/openapi-provisioning.json issueScopedCredential, {M}', 'ScopedCredential', 3, ADM, BACK, old='ApplicationClient::issue_scoped_credential (Rust)',
        note=NOBROWSER + ' The answer holds a secret: never logged.'),
    'issueUserDelegation/issueUserDelegation': f('delegation.issue', 'administration', 'AdministrativeClient.delegations.issue', 'AdministrativeClient::issue_user_delegation', f'input: the body of issueUserDelegation, {M}', 'UserDelegation', 3, ADM, BACK, old='ApplicationClient::issue_user_delegation (Rust)',
        note=NOBROWSER + ' The answer holds a secret: never logged.'),
    'approveEnrollment/approveEnrollment': f('enrollment.approve', 'administration', 'AdministrativeClient.enrollments.approve', 'AdministrativeClient::approve_enrollment', f'input: the body of contracts/openapi-enrollment.json approveEnrollment, {M}', 'EnrollmentApproval', 3, ADM, BACK, note=NOBROWSER),
    'revokeEnrollment/revokeEnrollment': f('enrollment.revoke', 'administration', 'AdministrativeClient.enrollments.revoke', 'AdministrativeClient::revoke_enrollment', f'enrollmentId: string, {M}', 'EnrollmentRevocation', 3, ADM, BACK, note=NOBROWSER),
    'claimEnrollment/claimEnrollment': f('enrollment.claim', 'enrollment', 'Enrollment.claim', 'EnrollmentClient::claim', f'enrollmentId: string, input: the claim body of contracts/openapi-enrollment.json, {O}', 'EnrollmentClaim', 3, ENR, old='EnrollmentClient::claim (Rust), BrowserEnrollment (browser)',
        note='Rust and the browser have it today under these names; Node and Python are new. No sign-in: the claim is the proof. Node and Python: no client exists yet at a claim, so the package runs the one-shot command `connect sdk-enrollment-claim` (see "Commands of the connect executable").'),
    **{f'incomingContactCommand/{n}': f(f'incoming-contact.{n}', 'administration', f'AdministrativeClient.incomingContacts.{n}', f'AdministrativeClient::{r}',
                                        f'input: the {n} command of contracts/openapi-incoming-contacts.json without its operation id, {M if w else O}', 'IncomingContactOutcome', 3, ADM, BACK,
                                        old='ApplicationClient::incoming_contact_command (Rust)', note=NOBROWSER)
       for n, r, w in (('list', 'list_incoming_contacts', 0), ('get', 'incoming_contact', 0), ('resolve', 'resolve_incoming_contact', 1), ('reject', 'reject_incoming_contact', 1))},
    'protectedTaskAccess/issue': f('task-access.issue', 'tasks', 'Client.tasks.issueAccess', 'Client::issue_task_access', f'input: the issue form of TaskAccessRequest (connect_protocol::tasks), {M}', 'TaskAccessResponse', 3, surfaces=BACK, old='CLI connect task-access only',
        note='Closed 23:10 UTC. The route takes the caller\'s own credential (the developer who owns the task), not an administrator, so it sits on Client.tasks and uses the application part of the configuration. Helper: verb `application_route` (`route: "task-access"`, `body`). browser: no, the server refuses any request that carries an Origin header (transports/task_access.rs). The answer holds a bearer: never logged.'),
    'protectedTaskAccess/revoke': f('task-access.revoke', 'tasks', 'Client.tasks.revokeAccess', 'Client::revoke_task_access', f'input: the revoke form of TaskAccessRequest, {M}', 'TaskAccessResponse', 3, surfaces=BACK, old='CLI connect task-access only',
        note='As task-access.issue.'),
    'canonicalTransportDiscovery/canonicalTransportDiscovery': f('transport.discovery', 'directory', 'Client.discoverTransports', 'Client::discover_transports', O, 'TransportDiscovery', 3, 'discovery', old='CanonicalHttpClient::transport_discovery',
        note='The server answers this route only to a signed-in caller (401 without a bearer), so it is a function of the client and uses the [application] part like the others: one GET with that bearer. Rust wraps CanonicalHttpClient::transport_discovery; Node and Python pass the helper as verb `application_route` (`route: "discovery"`).'),
}
EXCLUDED = {
    'telnyxObservation/message.received': 'The provider calls this address; no client of ours ever does. A function would only imitate the provider.',
    'telnyxObservation/message.finalized': 'As message.received.',
    'hostedHttpsReadiness/hostedHttpsReadiness': 'A readiness probe for the hosting platform on its own listener, with no sign-in and no API content.',
}



# The named exceptions (reviewer's rulings of 2027-01-01). The check reads both lists by name.
# SDK functions of the frozen contract that HTTP refuses: the function id and why.
SDK_ONLY = {id: 'HTTP refuses this command by a written rule: it needs an authenticated peer and media custody (the map\'s list of what HTTP refuses).'
            for id in ('connection.offer', 'connection.update', 'connection.end', 'stream.subscribe', 'stream.unsubscribe')}
# Two more things HTTP refuses that are not whole frozen functions: the selector in the map's list and what it is in the SDKs.
REFUSED_BESIDE = {
    'conversation.subscribe live:true': 'Live events are a mode of the frozen function `events`, whose finite reads are at the endpoint conversation.subscribe.',
    'dtmf.send': 'Key tones have no function on the current clients; they exist one layer below (Rust CanonicalClient::send_native_dtmf) and as an MCP tool.',
}
# Functions that send more than one request for one call. No new function may join this list.
SEVERAL_REQUESTS = {'message.receipts': 'Conversation.receipts follows the pages of one message inside one call; it is older than the one-request rule and stays as it is for v0.1.1.'}

MAP = 'docs/developer/session-runtime-transactions.html'
INVENTORY = 'contracts/http-endpoints.json'
CONTRACT = 'docs/developer/sdk-http-parity.json'
GUIDE = 'docs/SDK.md'
PAGE = 'docs/developer/sdk-http-functions.md'
BEGIN, END = '<!-- sdk-http-functions:begin (made by scripts/check-sdk-http-parity.py --write) -->', '<!-- sdk-http-functions:end -->'
WAVES = ((1, 'Files, tasks, inbox, availability, contact pairing, context'), (2, 'Other participant functions'),
         (3, 'Trusted administration, records, enrollment, discovery'))
SURFACE_LANGUAGE = {'rust': 'rust', 'node': 'typescript', 'python': 'python', 'browser': 'typescript'}


def snake(name):
    return re.sub(r'(?<=[a-z0-9])([A-Z])', lambda m: '_' + m[1].lower(), name)


def python_name(name):
    return '.'.join(part if part[:1].isupper() else snake(part) for part in name.split('.'))


def python_params(text):
    return re.sub(r'\b([a-z]+(?:[A-Z][a-z0-9]*)+)(\??:)', lambda m: snake(m[1]) + m[2], text)


def endpoints(root):
    """Every endpoint variant of the map as (route, operation), and the map's list of what HTTP refuses."""
    page = (Path(root) / MAP).read_text()
    mapping = json.loads(re.search(r'<script type="application/json" id="map">(.*?)</script>', page, re.S)[1])
    return [(h, op) for h in mapping['http'] for op in h['operations']], mapping['unsupported']


def rows(root, functions=None, excluded=None):
    """(rows, problems). One row for each endpoint variant and function."""
    functions = FUNCTIONS if functions is None else functions
    excluded = EXCLUDED if excluded is None else excluded
    found, result, seen = [], [], {}
    variants, _ = endpoints(root)
    keys = [h['operationId'] + '/' + op['name'] for h, op in variants]
    plain = lambda path: re.sub(r'\{[^}]*\}', '{}', path)
    inventory = json.loads((Path(root) / INVENTORY).read_text())
    # /mcp is another protocol (RMCP), named as such in the inventory; it has no REST operation.
    for path in sorted({plain(r['path']) for r in inventory['routes']} - {plain(h['path']) for h, _ in variants} - {'/mcp'}):
        found.append(f'route of {INVENTORY} without a row: {path}')
    for key in sorted((set(functions) | set(excluded)) - set(keys)):
        found.append(f'function without an endpoint: {key}')
    for key in sorted(set(functions) & set(excluded)):
        found.append(f'endpoint both excluded and given a function: {key}')
    for (h, op), key in zip(variants, keys):
        entry = functions.get(key)
        if entry is None and key not in excluded:
            found.append(f'endpoint without a function: {key}')
            continue
        for fn in (entry if isinstance(entry, list) else [entry] if entry else [None]):
            row = {'endpoint': f"{h['method']} {h['path']} \u00b7 {op['name']}", 'key': key, 'mode': op.get('mode', ''), 'listener': h.get('surface', '')}
            if fn is None:
                if not excluded[key]:
                    found.append(f'excluded without a reason: {key}')
                row['excluded'] = excluded[key]
            else:
                if seen.setdefault(fn['id'], fn) is not fn:
                    found.append(f"function id used twice: {fn['id']}")
                row.update(fn, python=python_name(fn['name']), python_params=python_params(fn['params']))
            result.append(row)
    return result, found


def new_functions(root):
    """The functions the packages did not have before, once each, in table order."""
    result = {}
    for row in rows(root)[0]:
        if 'id' in row and not row['have']:
            result.setdefault(row['id'], row)
    return list(result.values())


RUST_CLIENT = 'crates/connect-client/src'


def rust_declaration(root, rust):
    """'path:line' of the public async function `Type::name`. A private function, or one of that name on
    another type, is not it, so a function that is no longer public is refused instead of cited."""
    owner, name = rust.split('::')
    client = root/RUST_CLIENT
    wanted = re.compile(r'\s+pub async fn '+re.escape(name)+r'\b')
    found = []
    for path in [*sorted(client.glob('sdk/**/*.rs')), client/'sdk.rs', client/'enrollment/http.rs']:
        inside = None
        for number, text in enumerate(path.read_text().splitlines(), 1):
            block = re.match(r'impl(?:<[^>]*>)?\s+(?:\w+::)*(\w+)', text)
            if block:
                inside = block[1]
            elif text.startswith('}'):
                inside = None
            elif inside == owner and wanted.match(text):
                found.append(f'{path.relative_to(root)}:{number}')
    if len(found) != 1:
        raise ValueError(f'The Rust package declares {rust} as a public function {len(found)} times, not once')
    return found[0]


def call_pattern(row, language):
    """How a consumer spells the call, as scripts/lib/sdk_parity.py searches for it."""
    if language == 'rust':
        return r'\b' + re.escape(row['rust'].rsplit('::', 1)[-1]) + r'\('
    name = row['name'].split(' ')[0]
    name = python_name(name) if language == 'python' else name
    parts = [part for part in name.split('.') if not part[:1].isupper()]
    return (r'\.' if len(parts) < len(name.split('.')) else r'\b') + r'\.'.join(map(re.escape, parts)) + r'\('


def called(row, language, text):
    """Whether a consumer's text calls the function: spelled as in the table, or through a
    name the consumer gave the namespace (`files(client).inspect(`), when the namespace itself
    (`.files`) is written in the same file."""
    if re.search(call_pattern(row, language), text):
        return True
    if language == 'rust':
        return False
    name = row['name'].split(' ')[0]
    parts = [part for part in (python_name(name) if language == 'python' else name).split('.') if not part[:1].isupper()]
    return (len(parts) > 1 and re.search(r'\.' + re.escape(parts[-1]) + r'\(', text) is not None
            and all(re.search(r'\.' + re.escape(part) + r'\b', text) for part in parts[:-1]))


def contract(root):
    table, _ = rows(root)
    return json.dumps({'schema': 'connect-sdk-http-parity/1', 'source': [MAP + '#map', INVENTORY, 'scripts/lib/sdk_http_functions.py'],
                       'rule': 'Every HTTP endpoint variant has one SDK function under the same name and parameters in Rust, Node, Python and, where the row says so, the browser; or it is excluded with a reason.',
                       'rows': table, 'sdk_only': SDK_ONLY, 'refused_beside': REFUSED_BESIDE, 'fixed_counts': FIXED, 'commands': COMMANDS, 'several_requests': SEVERAL_REQUESTS, 'forced_refusal': {'functions': ['file.read'], 'code': 'capacity-exceeded', 'test': BUSY_TEST, 'hook': BUSY_HOOK}, 'http_refuses': endpoints(root)[1]}, indent=1, ensure_ascii=False) + '\n'


def line(row, full):
    clients = row['surfaces'] if row['surfaces'] == ALL else row['surfaces'] + ' only'
    cells = [f"`{row['id']}`", row['endpoint'], f"`{row['name']}`", f"`{row['python']}`", f"`{row['rust']}`", row['params'], row['result'], clients]
    return '| ' + ' | '.join(cells + ([row['old'] or 'none', row['note']] if full else [])) + ' |'


def tables(root, full):
    table, _ = rows(root)
    new = new_functions(root)
    head = '| id | HTTP endpoint | TypeScript (Node and browser) | Python | Rust | parameters (TypeScript spelling; Python and Rust use snake_case of the same names) | result | clients |'
    head += (' replaces in the older clients | notes |' if full else '') + '\n|' + '---|' * (10 if full else 8)
    text = ['\n### An answer the caller repeats\n\n' + 'File reads (`file.read`, `file.download`, `file.link.read`, `file.link.download`): ' + BUSY + ' ' + BUSY_FORCED + '\n', '\n### A request that is too large\n\n' + TOO_LARGE + '\n']
    for wave, title in WAVES:
        text.append(f'\n### {title}\n')
        for group in dict.fromkeys(r['group'] for r in new if r['wave'] == wave):
            text += [f'\n#### {group}\n', head] + [line(r, full) for r in new if r['wave'] == wave and r['group'] == group]
    text.append('\n### Commands of the connect executable\n\nThe Node and Python packages reach the server through these commands of the `connect` executable. They are not for people.\n\n| command | what it does |\n|---|---|')
    text += [f'| `connect {name}` | {what} |' for name, what in COMMANDS.items()]
    text.append('\n### Endpoints whose function the packages already had\n\n| HTTP endpoint | id | function (TypeScript / Rust) |\n|---|---|---|')
    text += [f"| {r['endpoint']} | `{r['id']}` | `{r['name']}` / `{r['rust']}` |" for r in table if r.get('have')]
    text.append('\n### Endpoints without a function\n\n| HTTP endpoint | reason |\n|---|---|')
    text += [f"| {r['endpoint']} | {r['excluded']} |" for r in table if 'excluded' in r]
    text.append('\n### Named exceptions\n\n| SDK function | exception |\n|---|---|')
    text += [f'| `{id}` | SDK only. {why} |' for id, why in SDK_ONLY.items()]
    text += [f'| `{selector}` | Refused over HTTP. {why} |' for selector, why in REFUSED_BESIDE.items()]
    text += [f'| `{id}` | Several requests for one call. {why} |' for id, why in SEVERAL_REQUESTS.items()]
    text.append('\n### What HTTP refuses\n\nFrom the same map as the endpoints:\n')
    text += [f"- {u['path']}: {', '.join(u['selectors'])}. {u['reason']}" for u in endpoints(root)[1]]
    return '\n'.join(text) + '\n'


def guide(root):
    """docs/SDK.md with its generated part renewed."""
    text = (Path(root) / GUIDE).read_text()
    if BEGIN not in text or END not in text:
        return None
    return text[:text.index(BEGIN) + len(BEGIN)] + '\n' + tables(root, False) + text[text.index(END):]


def page(root):
    return PAGE_HEAD + tables(root, True)


def generated(root):
    return {CONTRACT: contract(root), GUIDE: guide(root), PAGE: page(root)}


def exception_problems(root):
    """The frozen 28 are each at an endpoint or on SDK_ONLY, and both exception lists name real things."""
    found = []
    table, _ = rows(root)
    frozen = {m['id']: m['canonical_type'] for m in json.loads((Path(root) / 'contracts/sdk-gate-6-api.json').read_text())['methods']}
    at_endpoint = {r['id'] for r in table if r.get('have')}
    refused = {selector for entry in endpoints(root)[1] for selector in entry['selectors']}
    for id in sorted(set(frozen) - at_endpoint - set(SDK_ONLY)):
        found.append(f'{id}: a frozen SDK function with no HTTP endpoint and no named exception')
    for id in sorted(SDK_ONLY):
        if id not in frozen or id in at_endpoint:
            found.append(f'{id}: named as SDK only, but it is not a frozen function without an endpoint')
        elif frozen[id] not in refused:
            found.append(f'{id}: the map does not list {frozen[id]} among what HTTP refuses')
    for selector in sorted(set(REFUSED_BESIDE) - refused):
        found.append(f'{selector}: named as refused beside the frozen functions, but the map does not list it')
    known = {r['id'] for r in table if 'id' in r}
    for id in sorted(set(SEVERAL_REQUESTS) - known):
        found.append(f'{id}: named as sending several requests, but no such function')
    for id in sorted(set(SEVERAL_REQUESTS) & {r['id'] for r in new_functions(root)}):
        found.append(f'{id}: a new function may not send several requests')
    return found


# Commands of the `connect` executable that exist for the SDK packages. The check refuses
# an `Sdk…` command in the executable that this list does not describe.
MAIN = 'crates/connect-server/src/main.rs'
COMMANDS = {
    'sdk-stdio': 'Existing. The helper of a Node or Python client: one JSON line in, one out, for one owned Rust client (`--config`). Its profile stays `connect-sdk-helper/4`: the new lines (`application`, `application_bytes`, `application_route`, `recording_fetch`, `record_download`) are additions, no existing line changed, and package and executable are installed together.',
    'sdk-admin-stdio': 'Existing. The same for an administrative client in a trusted backend (`--config`). Its profile stays `connect-sdk-administration/2`; the new line `administration_http` is an addition.',
    'sdk-validate-envelope': 'Existing. Checks one frozen envelope from standard input locally; opens no configuration and no endpoint.',
    'sdk-validate-provisioning': 'Existing. Checks one provisioning request locally; opens no client and no configuration.',
    'sdk-enrollment-claim': (
        'New with `enrollment.claim` for Node and Python, where no client exists yet. One JSON object on standard input (at most 65,536 bytes, unknown keys refused): '
        '`{"endpoint": "<origin, for example https://host:8443>", "trust": null or "<path of a PEM root certificate>", "enrollment_id": "…", "body": <the claim body of contracts/openapi-enrollment.json>, "timeout_ms": 1..60000}`. '
        '`enrollment_id` must equal `body.enrollment_id`; `trust` null is the platform\'s trust; plain http only for loopback, as the enrollment client rules today. '
        'It sends one `POST /v2/enrollments/{id}/claim` to that endpoint with no sign-in, no retry and no configuration file, and writes one JSON object to standard output: '
        '`{"profile": "connect-sdk-enrollment-claim/1", "result": <EnrollmentCredential>}` or `{"profile": …, "error": {kind, certainty, operation, problem, observation}}`; a refused claim has certainty `refused` and an operation key with the command `enrollment.claim`. '
        'The result holds a credential: the command and the packages never write it to a log or to standard error. '
        'The command does not check that the credential belongs to the caller\'s key; the package compares `enrollment_id`, `device_id` and `key_id` with what it asked for before it keeps the credential.'),
}


def command_problems(root):
    text = (Path(root) / MAIN).read_text()
    declared = {re.sub(r'(?<!^)(?=[A-Z])', '-', name).lower() for name in re.findall(r'^    (Sdk[A-Za-z]+)\b', text, re.M)}
    return [f'{name}: an SDK command of the connect executable that the table does not describe' for name in sorted(declared - set(COMMANDS))]


# Fixed numbers. Moving an endpoint onto the list without a function, or a function
# onto an exception list, changes one of them where a reader sees it.
FIXED = {'new functions': 64, 'functions the packages had': 25, 'endpoints without a function': 3,
         'SDK only': 5, 'refused beside': 2, 'several requests': 1}


def count_problems(root, functions=None, excluded=None):
    table, _ = rows(root, functions, excluded)
    counted = {'new functions': len({r['id'] for r in table if 'id' in r and not r.get('have')}),
               'functions the packages had': len({r['id'] for r in table if r.get('have')}),
               'endpoints without a function': sum(1 for r in table if 'id' not in r),
               'SDK only': len(SDK_ONLY), 'refused beside': len(REFUSED_BESIDE), 'several requests': len(SEVERAL_REQUESTS)}
    return [f'{name}: {counted[name]}, the fixed number is {number}' for name, number in FIXED.items() if counted[name] != number]


def table_problems(root):
    found = rows(root)[1]
    if found:
        return found
    found += count_problems(root) + exception_problems(root) + command_problems(root)
    for path, text in generated(root).items():
        if text is None:
            found.append(f'{path}: the generated part has lost its markers')
        elif not (Path(root) / path).is_file() or (Path(root) / path).read_text() != text:
            found.append(f'{path} is stale: run scripts/check-sdk-http-parity.py --write')
    return found


PAGE_HEAD = '# SDK functions for every HTTP endpoint\n\nMade by `python3 scripts/check-sdk-http-parity.py --write` from `scripts/lib/sdk_http_functions.py`; do not edit by hand. The same table is in `docs/developer/sdk-http-parity.json` (for programs) and in [the SDK guide](../SDK.md).\n\nThe rule (owner, 2027-01-01): the SDK and the HTTP interface match. Every HTTP endpoint has one SDK function, with the same name and parameters in Rust, Node and Python, and in the browser where the row says so.\n\n## Rules every function follows\n\n1. **One place in every language: the current client and its handles.** Rust `sdk::Client`, `Conversation`, `Participant`, `Session`, `AdministrativeClient`; Node `NodeClient`; Python `Client`; browser `BrowserClient`. No new HTTP class, and nothing on the old clients (ConnectClient, NativeClient, HttpClient), which stay untouched.\n2. **How a call travels.** Rust: one crate-internal entry on `sdk::Client` that executes one application operation (writes included) through the existing application HTTP owner (`sdk/application_reads.rs`) and returns its outcome. Node and Python: ONE helper verb, `{"type":"application","operation":<the exact /v1/operations body>}`, answered with the server\'s outcome object unchanged (`helper/application.rs`). The named functions in Node and Python are thin wrappers over that verb that check the outcome kind. Browser: `browser_application_reads.ts` extended (fetch to /v1/operations, the same for WebTransport and WSS).\n3. **No `[application]` part in the configuration:** refused before anything is sent, exactly as `Conversation.receipts` is today (Rust `ErrorKind::Unsupported`; Node and Python the code their `receipts` gives). Not a new error kind. Never a fall back to the signed connection.\n4. **Tasks:** no `negotiate` function and no local guard on this path. `task.command` is one request; a server without connect-task/1 refuses it itself and that answer reaches the caller (condition 4).\n5. **Changing calls** take `MutationOptions`; its operation id is sent as the endpoint\'s `request_id` (membership: `operation_id`), so the caller\'s saved id is the parameter. `extensions` must be absent, else a validation error before sending. They return the result itself, not an `Operation`: these are not journalled canonical commands and `operation.get` does not know them. A caller who got no answer repeats the call with the same id; the SDK does not.\n6. **Reads** take `RequestOptions`. One request for one call: a page is one call, the caller follows cursors.\n7. **Parameters:** the same names in the three languages, camelCase in TypeScript, snake_case in Python and Rust. Rust takes the `input` object as a struct named after the function (`BeginFile`, `SetAvailability`, ...). Options are always last.\n8. **Results** are the protocol\'s existing types. Node, Python and the browser reuse the types and validators the old clients already have (`types.ts`, `tasks.ts`, `contacts.ts`; Python `*_validation.py`, `task_types.py`); move or import, do not copy. An answer of another kind than the row\'s is a `protocol` error.\n9. **Local checks** only form the request: types, non-empty identifiers, the numeric bounds the old clients already check. Everything else is the server\'s to refuse, and its public problem (code, category, reason) reaches the caller unchanged; the SDK\'s error has no message text.\n10. **Every HTTP path is in scope.** Paths outside /v1/operations: file bytes pass the helper as a second verb `application_bytes` (`direction`, `conversation_id`, `artifact_id`, optional `link`, `offset`, `limit` or base64 `data`, `request_id`); base64 exists only inside the helper\'s own framing, the HTTP body stays raw. Administration paths (record delete and redact, incoming contacts, credentials, delegations, enrollments, task access) sit on `AdministrativeClient` and pass its helper as one verb `administration_http` (`route`, `body`).\n11. **Capability name:** a client with an application part reports the feature `application-functions` beside `message-receipts`.\n12. **Tests (one name pattern).** Each language its own connect-server test program that starts a real server and drives an installed-package consumer: programs `gate6_sdk_http_rust`, `gate6_sdk_http_node`, `gate6_sdk_http_python`, `gate6_sdk_http_browser`; one test function for each group named `<rust|node|python|browser>_sdk_<group>_functions_match_http` (groups are the headings below, with `_` for `-`); consumers `sdk/tests/node_application_server_consumer.mjs`, `sdk/tests/python_application_server_consumer.py`, browser page `application-browser.mjs`, Rust `tests/support/sdk_application/<group>.rs`. The consumer spells each call literally as in the table (`.files.begin(`, `.begin_file(`), because the parity check searches for it. For each function: the result, a refusal without the right with its public code unchanged, one refusal for wrong input; changing calls also an exact repeat under the same id and a changed body under the same id. For each group one planted fault (the function sent to a neighbouring endpoint) that turns the test red. Files, in each language, one more test that forces the busy answer of a read by holding the file check (see "An answer the caller repeats").\n\n## The functions\n'
