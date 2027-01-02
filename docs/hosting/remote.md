# Host Connect on Linux

This guide takes you from a fresh Ubuntu host to a server that other computers
can reach. The supported Linux target is **Ubuntu 24.04 on ARM64**.

Status: Gate 6 draft for the current source, which is not released. No result on
this page is a qualification. The Gate 6 matrix, the installed rehearsal and the
live provider checks are still open.

Work through the steps in order. Each step says what you should see. If you see
something else, stop there and use [When something is wrong](#when-something-is-wrong).

## What each success proves

| You see | It proves | It doesn't prove |
| --- | --- | --- |
| `systemctl is-active connect` prints `active` | The process runs | That it listens |
| `ready transport=quic ... profile=connect/2` in the log | The native listener is open on this host | That another host can reach it |
| HTTP 200 from an HTTPS surface | TCP, TLS and that surface work | QUIC, WebRTC or telephone media |
| A signed read from another host | Network path, trust and credential work for that client | Audio or video |
| Both people hear or see each other | That media route works now | Any other route or network |
| A provider accepts an API request | The account and key work | That a phone rang or a text arrived |

HTTPS success is never proof of telephone media. SIP signaling and RTP audio use
their own UDP ports.

## 1. Install

Follow [Install on Ubuntu 24.04 ARM64](../LINUX_INSTALL.md). It covers the package,
its digest, the service account and the file layout. Then start the service on
its local profile once, before you open anything to the network:

```sh
sudo systemctl enable --now connect.service
sudo journalctl -u connect.service -n 30 --no-pager
```

You should see a line that starts with `ready transport=quic alpn=uctp/2 profile=connect/2`.

## 2. Plan the ports

Choose the ports you need. Nothing here opens a firewall for you.

| Use | Protocol | Setting |
| --- | --- | --- |
| Native clients (QUIC) and WebTransport (HTTP/3) | UDP | `bind` |
| Secure WebSocket (WSS) | TCP | `[websocket] bind` |
| HTTPS requests | TCP | one `[[https]]` block per surface |
| Browser media (WebRTC) | UDP range | `[webrtc.addressing] port_start` to `port_end` |
| SIP signaling | UDP | `[telephone] bind` |
| Telephone audio (RTP) | UDP range | `[telephone] media_port_start` to `media_port_end` |
| TURN relay, if you use one | UDP or TCP to the relay | `ice_services` |

- Use ports above 1023. The service has no right to bind lower ones.
- A TCP reverse proxy can't carry native QUIC, WebTransport or WebRTC media.
  Send that UDP traffic straight to the server.
- `http_bind` and `mcp` stay on loopback. Use `[[https]]` for other computers.
- Open only the ports you configured. Keep the administration surface on a
  private network.

## 3. Set up TLS and the listeners

Get a certificate that covers every public host name you use. Put the
certificate and its private key where only the `connect` account can read them.
A PEM chain starts with the server's own certificate.

Do not add `[record_https]` to a hosted configuration. In this version the
record address works only on a local installation with its own self-signed
certificate, and a server with a PEM chain refuses to start when it is
configured. Call records up to 128 KiB are delivered in the answer; a larger one
is answered 503 `record_delivery_unavailable`.

The TLS certificate and the server's **signing key** are different things. TLS
identifies the host. The signing key signs the server's replies, and clients pin
its public half. Never copy a new pin from an unverified connection.

Edit `/etc/connect/server.toml`. The names and addresses below are placeholders:

```toml
network_profile = "remote"
bind = "0.0.0.0:4433"
http_bind = "127.0.0.1:8080"
certificate = "/var/lib/connect/tls/chain.pem"
private_key = "/var/lib/connect/tls/key.pem"

[webtransport]
mount_path = "/connect"
allowed_origins = ["https://app.example.test"]
advertised_url = "https://connect.example.test:4433/connect"

[websocket]
bind = "0.0.0.0:8444"
mount_path = "/connect"
allowed_origins = ["https://app.example.test"]
advertised_url = "wss://connect.example.test:8444/connect"

[[https]]
surface = "application"
bind = "0.0.0.0:8443"
public_origin = "https://connect.example.test:8443"
allowed_origins = ["https://app.example.test"]

[[https]]
surface = "administration"
bind = "10.0.0.8:8445"
public_origin = "https://admin.example.test:8445"

[[https]]
surface = "health"
bind = "10.0.0.8:8446"
public_origin = "https://status.example.test:8446"
```

Keep the lines that the installer wrote for `database`, `orchestration_model`
and the signing key. Top-level lines must come before the first `[section]`.
An unknown or missing field stops the start with `Invalid canonical server
configuration`. The message doesn't name the field, so change one section at a time.

- `allowed_origins` takes exact browser origins, without a wildcard or a final slash.
- Behind an HTTPS proxy, list its address in `trusted_proxies`. The proxy must
  replace `X-Forwarded-Proto`, `X-Forwarded-Host` and `X-Forwarded-For`, and keep
  `Host` equal to the public name. Without the list, forwarded headers are refused.

Restart, then look for one line for each listener:

```sh
sudo systemctl restart connect.service
sudo journalctl -u connect.service -n 30 --no-pager
```

You should see `ready transport=quic`, one `https_surface=` line per block,
`webtransport=` and `websocket=`.

From another computer, check the public HTTPS name:

```sh
curl --silent --show-error --output /dev/null --write-out '%{http_code}\n' \
  -X POST https://connect.example.test:8443/v2/commands
```

`401` is the right answer: TLS and the listener work and you sent no credential.
This says nothing about UDP. Step 5 checks that.

To replace the certificate later, write the new files to the same paths and run
`sudo systemctl reload connect`. The log shows `tls_reload revision=... changed=true`.
If the new files are refused, the server keeps the old certificate and logs why.

## 4. Set up media addresses

Browser audio and video over secure WebSocket need WebRTC, and WebRTC needs the
`[websocket]` section from step 3. If the server is behind NAT, the public
address must forward one to one and keep every port number:

```toml
[webrtc]
profile = "opus-vp8"
max_peers = 16

[webrtc.addressing]
bind_ip = "10.0.0.8"
port_start = 50000
port_end = 50063
public_ip = "192.0.2.10"
ice_policy = "all"
```

If a browser's network blocks UDP, offer a TURN relay. Connect never picks a public
STUN or TURN service for you:

```toml
[[webrtc.addressing.ice_services]]
urls = ["turn:relay.example.test:3478?transport=udp", "turn:relay.example.test:3478?transport=tcp"]
username_ref = "RTC_TURN_USER"
credential_ref = "RTC_TURN_PASSWORD"
```

- List only `stun:` and `turn:` addresses here, `turn:` over UDP or TCP. The server
  starts with a `turns:` or `stuns:` address, but its media driver refuses that
  address, so no browser gets audio or video. A browser can use both kinds for
  itself, through the `iceServers` option of the browser SDK.
- `ice_policy = "relay"` sends all browser media through TURN and needs a TURN service.
- The server reads the TURN name and password when it starts. After you change
  them, restart it. Use credentials that live longer than the time between restarts.
- Give a browser its own short-lived TURN credentials from your backend. Never
  send it the shared secret of the relay.

The telephone addresses are in [Phone calls over SIP](providers.md#phone-calls-over-sip).
More detail: [remote media configuration](../developer/remote-media-configuration.md).

### Keep secrets out of server.toml

`server.toml` holds only the *names* of secrets. Two more files hold the rest:

1. Create `/etc/connect/environment` with mode 0600, as root. It has one
   `NAME=value` line for each secret, and one line that selects the second file:
   `CONNECT_SECRET_REFERENCES=/etc/connect/secret-references.toml`
2. `/etc/connect/secret-references.toml` maps each name to its variable. The
   `connect` account must be able to read it.

```toml
version = 1

[references.RTC_TURN_USER]
storage = "environment"
variable = "RTC_TURN_USER"

[references.RTC_TURN_PASSWORD]
storage = "environment"
variable = "RTC_TURN_PASSWORD"
```

A name that is missing here stays missing. Connect doesn't take another account's
key instead. Backups contain the names, never the values.

## 5. Enroll a client

A client needs its own Identity, credential, Device and signing key. Never give
it the operator's files.

| Client | How |
| --- | --- |
| Your own backend or agent, set up by an administrator | [`connect issue`](../developer/credential-installation.md) writes the complete client files. |
| A client that keeps its private key to itself | [Remote enrollment](../developer/remote-enrollment.md): the backend approves, the client signs its claim. |
| A browser | [Browser enrollment](../developer/browser-enrollment.md), bound to one exact origin. |

The first credentials and the server's signing key expire 30 days after `init`.
Renew them before that date.

Now test the whole path. On **another computer**, with the client files you issued:

```sh
connect request --config client.toml --envelope < conversation-list.json
```

Use [this request file](../operations/requests/conversation-list.json). An answer
with `result.Ok` shows that UDP, TLS, the signing pin and the credential all work
for this client. `connect health` on the server itself doesn't show that.

## 6. Provision Endpoints

An Endpoint is a verified address at which a Participant can be reached: a
native device, a browser, a telephone number or an AI voice. Provisioning is one
step and verification is another:

1. Create the Identity and the Endpoint with the [provisioning commands](../developer/provisioning.md).
   A new Endpoint is **not verified**.
2. Confirm through your own trusted check that the person controls that address.
   Then send `verify_endpoint` with a reference to that check.

A verified Endpoint doesn't give consent for a text, doesn't add anybody to a
Conversation and doesn't prove that a call would be answered.

## 7. Check that you are ready

Do these checks from outside, with real clients:

1. **Messages.** Two enrolled people send each other a Message. Each reads it once.
2. **Voice.** Both join a Session and hear each other. A connected call without
   audio in both directions isn't ready.
3. **Video**, if you use it. Both see moving pictures.
4. **Relay**, if you use TURN. Repeat the voice check from a network that blocks UDP.
5. **Restart.** Restart the service. History is still there, and a repeated
   request with the same `operation_id` has one effect.
6. **Backup.** Make a backup and restore it into a new directory, as described in
   [the install guide](../LINUX_INSTALL.md#stop-back-up-restore-upgrade).

Then set up each provider you need with the [provider guide](providers.md).

## Set a budget and clean up

- Decide on a spending limit with each provider before the first call. Connect
  doesn't know your prices and doesn't stop at an amount of money.
- `limits` in `server.toml` bounds connections, requests and file sizes. When a
  limit is reached, the server answers 429 or 503 and accepts nothing.
- `limits.sessions` bounds the Sessions that are open at the same time. A
  Session that has ended doesn't count. One read of events can name at most
  that many Sessions, so don't set it below the number of Sessions one reader follows.
- `limits.journal_events` and `limits.operation_receipts` bound what the server
  ever saves, not what is open. They count every call, message and task since the
  installation was made, and ending a call gives no room back. At the default of
  100,000 each, that is about 4,000 calls between two people with sound on one
  device each. Calls with more people, moves or key presses use more.
  - At the limit a new call, message or task is refused with `capacity-exceeded`
    and nothing of it is saved. Calls that are open can still be answered, left
    and ended.
  - To go on, raise both values in `server.toml` and restart the service. Do it
    before the limit is reached, because sound stops while the server restarts.
    Everything saved stays.
  - Each saved call takes about 10 KB of disk and 50 KB of memory. The server
    reads all of them when it starts, so a start gets slower as calls add up.
    A development build needed 16 seconds for 3,000 calls in 300 Conversations.
    With one call in each of 10,600 Conversations it needed 63 seconds.
    Calls that are all in one Conversation take much longer: 36 seconds for
    3,000 and almost five minutes for 10,000.
- When you finish a trial, end every Session. Check in the provider's console
  that no call is still running. Then revoke the credentials with `connect revoke`,
  stop the service, and close the ports. Delete keys at the provider that you no longer need.
- Stopping the server isn't proof that a phone call ended. If an operation is
  `unknown`, look at the provider before you do anything else.

## When something is wrong

Each row has one check and what it should show.

| Problem | Check | What the result means |
| --- | --- | --- |
| The service doesn't stay up | `sudo journalctl -u connect.service -n 50 --no-pager` | The last error says what was refused. `Invalid canonical server configuration` means a wrong, missing or unknown setting. After three failed starts in two minutes systemd stops trying. Fix the cause, then run `sudo systemctl reset-failed connect`. |
| A library is missing | `ldd /opt/connect/current/bin/connect` | A `not found` line names it. Install the packages from the install guide. |
| No `ready` line | `sudo ss -lunp \| grep connect` | No line for your `bind` port means the native listener isn't open. Read the error in the log. |
| Local works, remote doesn't | `sudo tcpdump -ni any udp port 4433` while the client connects | No packets: a firewall, DNS or NAT problem. Packets arrive but the client fails: check trust and names next. |
| TLS name or trust error | `openssl s_client -connect connect.example.test:8443 -servername connect.example.test </dev/null` | `Verify return code: 0 (ok)` and the right name mean that HTTPS trust works. Native clients use only the certificate file in their own configuration. |
| `401` with a credential | `connect health --config <client>.application.toml` | Another refusal means that the credential is expired, revoked or for another server. Issue a new one. |
| `403` | Compare the command's permission in the [HTTP reference](../reference/server-http.html#commands) with the credential's operations and recipients | A missing entry needs a new credential. Membership and roles don't add permissions. |
| The browser is refused, curl works | Compare the page's exact origin with `allowed_origins` and with the enrollment | Both must match, including the port. |
| Connected, but no sound | Watch the UDP range with `tcpdump` during a call | No packets: ports or `public_ip`. Packets in one direction only: NAT that changes ports. Packets in both directions: check microphone permission and the Stream subscription. |
| Works at home, not in an office | Repeat with `iceTransportPolicy: "relay"` in the browser | If this works, the network blocks UDP and needs TURN. If it doesn't, check the TURN address, name and password. |
| A command timed out | Send `operation.get` with the original `operation_id` | `completed` means it worked. `unknown` means an outside effect may have happened. Don't send it again under a new ID. |

Don't publish raw logs, configuration, tokens or keys when you ask for help. Don't
solve a problem by turning off certificate checks or by making `/opt/connect`
writable.

See also the [operations guide](../operations/README.md) for credential rotation,
reconciliation, retention and recovery.
