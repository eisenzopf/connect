# Write an independent UCTP client

This guide is for people who write a client in another language, without a
Connect SDK. It covers commands, events and errors. The last sections say what
you need for media and how to report conformance.

Status: Gate 6 draft for the current source, which is not released. Independent
conformance is a separate Gate 6 task (G6-094) and is still open.

## What to read

| You need | Source |
| --- | --- |
| The rules | [connect/2 contract](../../contracts/connect-uctp.md) |
| The exact shape of each envelope | [Envelope schema](../../contracts/schemas/uctp-envelope-2.schema.json) |
| A readable list of types, transports and clauses | [Protocol reference](../reference/protocol.html) |
| Test data | [Protocol vectors](../../contracts/uctp-vectors) and [fixtures](../../contracts/fixtures) |
| A small working client | [connect2.py](../../examples/independent-uctp-client/connect2.py) |

`connect2.py` uses an independent QUIC library (`aioquic`) and its own framing,
JSON signing and checks. It shares no code with Connect. It has no media.
The older `client.py` beside it speaks `connect-control/1` over `uctp/1`. Current
servers refuse that protocol, so don't start from it.

## Run the example

You need Python 3.11 or newer and a server. From the repository root:

```sh
python3 scripts/prepare-independent-uctp.py
connect init --directory .local/independent --example review-loop --bind 127.0.0.1:4433
connect serve --config .local/independent/server.toml
```

When the server prints `ready transport=quic alpn=uctp/2 profile=connect/2`, open a
second terminal:

```sh
echo '{"type": "conversation.list", "payload": {"limit": 20}}' |
  .local/independent-uctp/venv/bin/python examples/independent-uctp-client/connect2.py \
    --config .local/independent/reviews.toml
```

You should see two lines. The first has `ready` and your Identity. The second has
`Ok` and ends with an `ack` envelope.

A change needs an `operation_id` in `scope`:

```json
{"type": "conversation.create", "payload": {"tenant_id": "tnt_default", "policy": "persistent"}, "scope": {"operation_id": "my-create-1"}}
```

Send that line twice. Both answers name the same Conversation, because the ID is the same.

## Connect and frame

1. Open QUIC with the protocol name (ALPN) `uctp/2`. Check the server's TLS
   certificate and name against the file in your configuration.
2. Open one bidirectional stream. All commands and replies use it.
3. Write each envelope as a 4-byte length, most significant byte first, and then
   that many bytes of UTF-8 JSON. A frame holds 1 byte to 1 MiB of JSON.
4. Refuse a wrong length, invalid UTF-8, repeated JSON keys, or any `v` other than `2`.

Browsers use the same envelopes. WebTransport has its own `h3` connection with
the same framing. The [WebTransport contract](../developer/canonical-webtransport.md)
has the details.

## Sign and check signatures

Every signed envelope has `"signature": {"keyid": …, "alg": …, "sig": …}`.

1. Take the envelope without `signature`.
2. Write it as canonical JSON ([RFC 8785](https://www.rfc-editor.org/rfc/rfc8785)).
3. Sign those bytes with `EdDSA` (Ed25519) or `ES256`. An ES256 signature is the
   64 bytes of `r` and `s`, not the DER form.
4. Write `sig` as base64url without `=`.

The private key files from `connect init` and `connect issue` are PKCS#8 with the
public key added. Some libraries refuse that form for Ed25519. `connect2.py`
shows how to read the 32-byte key from it.

Check every envelope from the server in the same way, with the server key that
you got from trusted setup. Also check the key ID, the algorithm, the dates of
the key and the age of `ts`. The server refuses an envelope that is older than five
minutes or more than 30 seconds in the future, so keep your clock right.

## Authenticate

You have ten seconds from the moment the connection opens.

| Step | Envelope | Notes |
| --- | --- | --- |
| 1. You | `auth.hello` | Not signed. Has your Device, `"auth_methods": ["bearer"]` and `"application_profiles": ["connect/2"]`. |
| 2. Server | `auth.challenge` | Check that it offers `bearer` and `connect/2`. If it doesn't, stop. Don't send the credential. |
| 3. You | `auth.response` | Signed. `in_reply_to` is the ID of the challenge. Has `method` and `credential`. |
| 4. Server | `auth.session` | Check the Identity and the profile. |

After eight failed attempts the server closes the connection. Signing in doesn't
put you into a Conversation or a Session.

## Send commands and read replies

- `id` is new for every envelope. `operation_id` names the change. Save it with the
  whole command **before** you send.
- `in_reply_to` links a reply to your envelope. Read until `ack` or `error`. A reply
  has at most 128 envelopes and 2 MiB.
- The `ack` ends the reply. `operation.updated` tells you the state of the change.
- If the connection breaks, connect again and send `operation.get` with the
  original ID. You can also repeat the same command with the same `operation_id`
  and a new `id`. Never make a new `operation_id` because a reply is missing.
- `error` has `code`, `category` and `reason`. Decide by `reason` first. The
  [problem table](../reference/server-http.html#problems) shows which answers are uncertain.

## Read events

1. Send `conversation.subscribe` without `after`. The answer starts with a
   snapshot. Its `ack` has the cursor in `details.cursor`. Store both.
2. Later, send `conversation.subscribe` with that cursor in `after`.
3. Handle each `conversation.event` in order. Then save its cursor.
4. Drop an event whose ID you have already handled.
5. If the answer is `resync_required`, start again with a snapshot.

A subscription is live for a limited time. Renew it before it ends. The
[event contract](../../contracts/connect-events.md) has the exact rules.
`connect2.py` reads finite pages with `"live": false`. It doesn't follow live events.

## Add media

A client without media is complete for messages. Say so in your report. For audio
and video, implement these in order:

1. Negotiate with `connection.offer` and `connection.answer`. Use only the
   formats that you can really decode.
2. Subscribe to Streams. Joining a Session doesn't subscribe you.
3. Send and receive RTP in QUIC datagrams, as in the
   [media contract](../../contracts/connect-media-v2.md) and the
   [codec profile](../../contracts/native-codec-profile.md).
4. Report readiness only after you decoded real frames. See the
   [activation profile](../../contracts/native-activation-profile.md).
5. Stop at once when the Connection, Stream or generation ends.

## Report conformance

The [conformance ledger](../reference/protocol.html#ledger) lists every clause. For
each clause that your client covers, record:

- your client's version and its source digest,
- the server's version and digest,
- the exact command you ran and its output,
- `passed`, `failed` or `not implemented`.

Test refusals too: a wrong signature, a wrong server key, a stale time, a
repeated envelope, a changed command under an old `operation_id`, and an oversized
frame. The tests of the example show the client side:

```sh
.local/independent-uctp/venv/bin/python -m unittest discover -s examples/independent-uctp-client
```

You should see `OK`. These tests use no server and prove nothing about one. A
client that passes for commands isn't proven for media.
