# Set up telephone, text and AI providers

Connect works without any provider. Add one only when you need it, and check each
one by itself. First finish [Host Connect on Linux](remote.md).

Status: Gate 6 draft for the current source, which is not released. Checks with
real provider accounts are a separate Gate 6 task and are still open.

## Before you start

Local success and provider readiness are two different things. The local tests
use fake providers on this computer. They show that Connect behaves correctly.
They don't show that your account, number or network works.

For each provider you need all of these. One never stands in for another:

| Requirement | Who confirms it |
| --- | --- |
| An account with an API key or SIP login, and a spending limit | You, in the provider's console |
| The key as a [secret reference](remote.md#keep-secrets-out-of-servertoml), not in `server.toml` | The server, when it starts |
| A verified Endpoint for each person and AI | Your trusted backend |
| A credential for each owner, with the right operations and recipients | Your administrator |
| Consent, for texts and calls to people | Your enrollment service |
| A real test with a number that you own | You |

Every name in this guide that holds a secret needs an entry in your secret
reference file. That includes `TELNYX_API_KEY`, `VAPI_PRIVATE_KEY`,
`CONNECT_SMS_AUTHORITY_TOKEN` and the SIP password name. Once that file is
selected, Connect doesn't look at other environment variables for them.

Connect keeps "set up" and "reachable" apart. If it has no fresh observation of an
Endpoint, it says `unknown`. That isn't a failure and isn't a pass. You decide
whether a call may be tried anyway.

A live test costs money and reaches a real person or phone. Name the numbers,
the number of calls and the limit first. Installing Connect doesn't give you
permission to call anybody.

## Phone calls over SIP

You need a SIP trunk, its login, and UDP ports for signaling and audio.

```toml
[telephone]
bind = "10.0.0.8:5060"
media_bind_ip = "10.0.0.8"
advertised = "192.0.2.10:5060"
media_public_ip = "192.0.2.10"
media_port_start = 51000
media_port_end = 51063

[[telephone.initial]]
endpoint_id = "TELEPHONE_ENDPOINT_ID"
endpoint_credential_id = "PERSON_CREDENTIAL_ID"
route_credential_id = "TRUNK_ACCOUNT_CREDENTIAL_ID"
route_reference = "main_carrier"
sip_authority = "carrier.example:5060"
timeout_seconds = 30

[telephone.outbound]
proxy_uri = "sip:carrier.example;lr"
identity_uri = "sip:account@carrier.example"
auth_username = "account"
auth_password_env = "CONNECT_CALLBACK_SIP_PASSWORD"

[telephone.carrier_networks]
main_carrier = ["203.0.113.0/24"]
```

- `advertised` is the public signaling address. `media_public_ip` is the public
  audio address. Both need a NAT that keeps port numbers.
- **List your carrier's networks before the first call.** The key is the route's
  `route_reference`. Without it, a call ends at the moment it is answered if the
  carrier continues from another machine. The log then says `names an address
  outside its networks` and gives the address.
- `initial` allows the first call to a person. Each entry names one verified
  telephone Endpoint, its credential, the trunk account and a timeout of 1 to 30
  seconds. The Endpoint's `secret_ref` must equal `route_reference`. See [initial telephone calls](../developer/initial-telephone-admission.md).
- `routes` allows a person to move from a device to a phone during a Session.
  See [telephone replacement](../developer/telephone-replacement.md).
- The server doesn't start with a `[telephone]` section that has no entry in
  either list. Without the section it makes no calls. A client can only name an Endpoint. It can never
  give the server a number or host to dial.

**Check it.** Call one phone that you own. You should hear both directions, and
the Session should show that Connection as ready. Hang up, then confirm in the
carrier's console that the call ended. If you hear nothing, use the
[sound row in the hosting guide](remote.md#when-something-is-wrong) with your RTP
port range. An answered call without sound is not ready.

## SMS with Telnyx

Sending a text needs more than a number and a key.

1. **Register.** Complete the registration that Telnyx and the carriers ask for
   before you send texts to people. Connect can't do or check this.
2. **Create Endpoints.** Provision and verify an `sms` Endpoint for your own
   Telnyx number, and one for each person.
3. **Record consent.** Connect sends only when your enrollment service says that
   this person agreed to texts from this number in this Conversation. Set
   `CONNECT_SMS_AUTHORITY_URL` and `CONNECT_SMS_AUTHORITY_TOKEN` (at least 32
   characters) in the server's private environment. The address must use HTTPS,
   or HTTP on loopback. If the answer is missing or too old, Connect doesn't send.
   See the [complete snapshot format](../SETUP.md).
4. **Create the route.** It ties one Conversation member to your number and to
   that person's number. The [route settings](../developer/canonical-provider-messages.md#set-up-a-route)
   explain each line.
5. **Select the account and both Endpoints**, together with the route:

```toml
[provider_messages]
operator_credential_id = "OPERATOR_CREDENTIAL_ID"

[[provider_messages.accounts]]
connector = "telnyx"
secret_reference = "TELNYX_API_KEY"

[[provider_messages.endpoints]]
route_id = "support-sms"
connector = "telnyx"
transport = "sms"
endpoint_id = "PERSON_SMS_ENDPOINT_ID"
source_endpoint_id = "YOUR_NUMBER_SMS_ENDPOINT_ID"
account_credential_id = "ACCOUNT_OWNER_CREDENTIAL_ID"
secret_reference = "TELNYX_API_KEY"

[[provider_messages.routes]]
id = "support-sms"
connector = "telnyx"
identity_id = "PERSON_IDENTITY_ID"
credential_id = "PERSON_DELEGATE_CREDENTIAL_ID"
conversation_id = "CONVERSATION_ID"
target = "+15555550101"
source = "+15555550102"
incoming_to = "all"
enabled = true

[provider_messages.telnyx_callbacks]
bind = "127.0.0.1:8087"
verification_key = "BASE64_TELNYX_PUBLIC_KEY"
```

Add one `endpoints` block and one `routes` block for each person. The callback listener has one route, `POST /webhooks/telnyx`. Put your HTTPS proxy
in front of it and give Telnyx that public address. The proxy must pass the body and the
Telnyx headers unchanged, because Connect checks the signature over the exact bytes.

**Check it.** Send one text to a phone that you own. `Accepted` means that Telnyx
took it. Only a signed callback makes it `delivered`. Then reply STOP from that
phone and send again: Connect must refuse. Reply START to allow new texts.

If a text is `uncertain`, Connect doesn't send it again. Don't send it under a new
ID to find out. More: [provider messages](../developer/canonical-provider-messages.md).

**An account that only receives.** The account line `receive_only = true` is for a
contributed connector that takes messages in and cannot send. Telnyx and Vapi don't
need it. Its connector must declare `MessageReceive` and must not declare
`MessageSend`; Connect never asks it to send and refuses at start when the line and
the connector disagree. Without the line, every account's connector must be able to
send. More: [connectors](../CONNECTORS.md).

## AI chat and voice with Vapi

Chat and voice are separate. Each needs an AI Identity and its own verified
Endpoint.

**Chat** uses the same `[provider_messages]` section, with `connector = "vapi"`,
`transport = "vapi-chat"` and the AI's `vapi-chat` Endpoint. It has no source
Endpoint and carries no audio. Its route has the AI as the member and the
assistant's ID as `target`, and no `source`.

**Voice in a Session** needs a native client for the AI, issued like any other
client, and a voice target:

```toml
[public_vapi]
secret_references = "/etc/connect/secret-references.toml"

[[public_vapi.targets]]
native_peer = "/var/lib/connect/assistant/client.toml"
provider_endpoint = "VAPI_VOICE_ENDPOINT_ID"
secret_ref = "VAPI_PRIVATE_KEY"
api_base = "https://provider-api.example.test/"
websocket_origin = "wss://provider-media.example.test/"
model = "MODEL_YOU_CHOSE"
application_prompt = "Use only the history you are given."
context_timing = "after-creation"
reachability = "require_fresh"
```

Replace the two `example.test` addresses with the ones in Vapi's own
documentation. Connect has no default for them and none for the model.

- The AI hears and remembers only what it may see in that Conversation. When
  somebody joins, Connect ends that provider call and starts a new one with new context.
- An assistant that this server hosts needs no `reachability` line. The setting
  matters only for an Endpoint the server does not host: `"require_fresh"`
  refuses a call when its state is unknown, `"allow_unknown"` tries anyway.
- The server does not start when the assistant's own credential lacks an
  operation it needs, and names the credential's id and each missing operation.
  The list is in the [developer page](../developer/public-assistant-host.md).
- An application answers the assistant's invitations with a credential of its
  own. It never needs the credential in the assistant's `native_peer` file.

**Vapi's own telephone calls** use `[provider_voice]`. That profile controls the
call but carries no audio through Connect. See [provider telephone control](../developer/provider-session-voice.md).

**Check it.** Invite the AI to a Session and ask it a question. You should hear an
answer to that question. The accepted invitation alone proves nothing about audio.
End the Session and confirm in Vapi's console that the call ended. More:
[public assistant hosting](../developer/public-assistant-host.md).

## Turn a provider off

1. End the Sessions that use it.
2. Remove its section from `server.toml` and restart the server.
   For texts and AI chat, read [Turn a route off](#turn-a-route-off) first.
3. Revoke its Endpoint and credentials.
4. Check the provider's console for live calls and queued messages.
5. Delete or rotate the key there, and remove the callback address.

If a call or text is still `unknown`, keep its `operation_id` and settle it
first. [Release a call that still blocks a Conversation](../LINUX_INSTALL.md#release-a-call-that-still-blocks-a-conversation)
explains what you need to know before you do.

### Turn a route off

**Deleting only the `routes` block doesn't stop texts or AI chat.** The server has
saved the route, and it keeps working while its `endpoints` block is there.

1. Delete both the `endpoints` block and the `routes` block with this route's ID,
   and restart the server. If it was the only route of that account, delete the
   `accounts` block too. If no route is left, delete all of `[provider_messages]`.
   From the restart, nothing goes to the provider through this route.
2. Revoke the Endpoint of the person or the AI. Don't skip this. Messages to them
   still wait in a queue, and the server sends those if somebody puts the
   `endpoints` block back. After you revoke the Endpoint, the server refuses to
   start with that block.

To use the provider again later, create a new Endpoint and a route with a new ID.
