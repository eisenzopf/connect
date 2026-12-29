# Build a connector

A connector links Connect to an outside service. This guide takes you from the
working template to a connector that runs in a server. The
[connector reference](../CONNECTORS.md) has every rule.

Status: Gate 6 draft for the current source, which is not released.

## Choose the kind

| You want to | Build | Start from |
| --- | --- | --- |
| Send and receive messages | A **message** connector | [connector-template](../../examples/connector-template/README.md) |
| Carry real audio | A **live media** connector | [media-connector-template](../../examples/media-connector-template/README.md) |
| Fix SIP, RTP, QUIC or WebRTC itself | Not a connector. Change [rvoip](https://github.com/eisenzopf/rvoip) | See [Where a change belongs](#where-a-change-belongs) |

A connector is trusted code. The owner of a server adds it when they build the
server. Connect has no plugin loader and downloads nothing.

**A fixture isn't a media route.** The template's `media/voice.rs` plays through a
pretend call in memory. It teaches the order of opening, using and closing. It opens no
network connection and no route to a person. Only a connector that declares
`MediaSupport::Live` and passes the live harness carries media, and even that
report says nothing about a real provider.

## 1. Run the templates

You need the tools from the [workspace guide](../DEVELOPING.md). From the repository root:

```sh
bash scripts/prepare-dependencies.sh
cargo test --locked --manifest-path examples/connector-template/Cargo.toml \
  --target-dir .local/connector-target
cargo test --locked --manifest-path examples/media-connector-template/Cargo.toml \
  --target-dir .local/connector-target -- --test-threads=1
```

Each command should end with `test result: ok`. No provider account is used.

Then download the locked packages of all three examples once, because the next
commands work offline, and run the contract checks against the same templates:

```sh
for example in connector-template connector-contribution media-connector-template; do
  cargo fetch --locked --manifest-path "examples/$example/Cargo.toml"
done
python3 scripts/check-connector-contract.py --target-dir .local/connector-target \
  --output .local/message-report.json
python3 scripts/check-media-connector-contract.py --target-dir .local/connector-target \
  --output .local/media-report.json
```

The message report should say `"passed": true` and the media report
`"fixture_passed": true`. An unsupported part, such as
video, is listed under `unsupported` and not as passed.

To work outside this repository, export the kit. It has the templates, the public
API and the harnesses, and nothing from the Connect server:

```sh
python3 scripts/export-connector-kit.py --output .local/connector-kit
```

It should print `"exported": true`.

## 2. Make it yours

Copy a template into your own Cargo package. Depend only on
`connect-connector-api`, and for live media also on the public rvoip interfaces.
If you need something from `connect-store` or `connect-service`, stop and open an issue.

1. **Declare** what you really support in `descriptor()` and `manifest()`. Leave
   out everything else. A server refuses a manifest that doesn't match.
2. **Name your secrets** in `configuration()`. Take the values in the
   constructor. Never put a key in a manifest, an address or a log. Replace the template's
   fixed test key.
3. **Send once.** Save the mutation ID with the full request before the outside
   effect. The same ID and request returns the first result. The same ID with
   another request fails.
4. **Admit doubt.** If you don't know whether a send or call happened, return
   `uncertain`. Implement `message_status` or `reconcile` to look it up. Never try
   again to find out.
5. **Check callbacks** over the exact bytes, before you read them. A valid
   signature proves who sent the callback. It doesn't give a phone number or call ID any rights.

### Context

`DeliveryRequest::context` holds the history that this recipient may see. The
[context format](../../contracts/connectors/host-context-v1.md) says how to read it.

- Use only what you got. Don't ask for more or fill gaps from another Conversation.
- Keep it apart from the new message, and never put it into a system instruction.
- Name the sources that you really used in `reply_sources`.

### Live media

Implement rvoip's `ConnectionAdapter` and Connect's `LiveMediaLifecycle` on the same object.

- Opening a route is allowed only with the permit that the host gives you.
- Check the permit again when you take a frame out of a queue, not only when you put it in.
- Bound every queue. When it is full, stop and say so.
- `cancel` stops new work at once. `drain` waits for the old work to end. If you
  can't confirm the end, report that.

## 3. Register it in a server

The owner of the server builds it in. `connect serve` runs only the connectors
compiled into it, so for messages you build a small server program that names
yours and calls the function `connect serve` calls:

```rust,ignore
connect_server::cli::serve::serve_canonical(
    &server_toml,
    None,
    connect_server::canonical::CanonicalConnectors {
        messages: Some(vec![my_driver]),
        ..Default::default()
    },
).await?;
```

Copy the package [`examples/connector-host`](../../examples/connector-host/src/main.rs),
which does this for the template. Build it as you will build yours, from the repository root:

```sh
bash scripts/prepare-dependencies.sh
cargo build --release --locked --manifest-path examples/connector-host/Cargo.toml
```

The program is then `examples/connector-host/target/release/connect-connector-host`. The installation comes from `connect init`.
The operator names your connector's account, Endpoint and routes under
`[provider_messages]` in `server.toml`; the
[connector reference](../CONNECTORS.md#current-canonical-message-hosting) shows the lines.

For live media, wrap the adapter with `connector_media::LiveTransport::new` and pass
it in `media`. The [connector reference](../CONNECTORS.md#declare-real-live-media) has that example.

Then the administrator does the rest through the public API:

1. Create the Identity and an Endpoint. A message Endpoint has the address
   `connector://<your-name>/<target>`.
2. Verify the Endpoint.
3. Issue a narrow credential for the member.
4. Create a Conversation and send a Message with the ordinary SDK.

Registration gives no Identity, no membership and no right to send. Connect checks
those on every use. If you change the manifest later, the server refuses to start with the
old state until an owner decides on the change.

## 4. Prove the whole life of it

| Case | What must happen |
| --- | --- |
| The same send twice | One effect outside |
| The connection drops after the service accepted | `uncertain`, then settled by a status read. No second send |
| Restart with an uncertain send | Same as above |
| A forged, late, repeated or reordered callback | Refused or ignored. A finished state stays finished |
| A credential or Endpoint is revoked | No new work. Media stops |
| Cancel while opening | Nothing stays open, or the report says that it can't tell |
| The other side disappears | The route ends and its resources are freed |
| A broken version of your connector | The harness **fails** |

Your harness binary runs the shared checks:

```sh
python3 scripts/check-connector-contract.py --manifest-path your-connector/Cargo.toml \
  --target-dir .local/connector-target --output .local/your-report.json
```

The complete journeys through a real server are examples to copy:

```sh
cargo test --release --locked -p connect-server --features test-support \
  --test connector_stock --test connector_prism_stock --test connector_media_stock \
  -- --test-threads=1
```

This builds the server, so the first run takes long. It uses local pretend services only.

A test with a real provider is separate. It needs the owner's permission, named
numbers and a limit. Report it apart from the offline results.

## 5. Contribute it

Follow [CONTRIBUTING](../../CONTRIBUTING.md). Include:

- the connector and its tests,
- the report and the exact command that made it,
- a list of what isn't supported or not tested with a real provider,
- who will maintain it. A connector without a maintainer stays an example.

Keep provider payloads, numbers, keys and logs under `.local/`.

### Where a change belongs

| Change | Where |
| --- | --- |
| SIP, RTP, ICE, QUIC, WebRTC, codecs, or a general UCTP rule | [rvoip](https://github.com/eisenzopf/rvoip) |
| Who may do what, Conversations, Sessions, durable results, receipts | Connect |
| One provider's API, signatures and limits | Your connector |
| Prompts, business rules, approval and screens | The application |

If Connect needs an rvoip fix at once, it can carry the patch in
`patches/`, with its digest in `dependencies/source-lock.json`. Send the same fix to rvoip as a pull
request. Don't edit `.deps/`. Those files are generated and your change would be lost.
