# Connect on Ubuntu 24.04 ARM64

The primary Linux installation is a versioned binary archive and a systemd
service. Build on native Ubuntu 24.04 ARM64 with the repository's pinned Rust
1.97.1 toolchain. Building a package does not publish it. Published versions, their
checksums and their known limits are on the [releases page](https://github.com/eisenzopf/connect/releases).
A completed installation says nothing about browser media, a carrier or a remote
deployment; check those separately. Development checkouts are not the installed runtime.

## Build a package

On a clean committed checkout, install build prerequisites:

```sh
sudo apt-get update
sudo apt-get install -y build-essential clang cmake pkg-config libopus-dev libssl-dev ffmpeg
python3 scripts/package-linux.py
```

The script prepares the recorded upstream dependencies before building the
normal `connect` release binary without `test-support`. It copies license texts,
source-lock provenance, source hashes, linked-library diagnostics and the
installer into `dist/connect-*-ubuntu-24.04-arm64-<revision>.tar.gz`, with a SHA256
sidecar. No provider credentials, model account, Node, Python SDK, Rust compiler,
source checkout or writable source tree is required to run this native server.
Python 3.12 is needed only for installation. Optional model workers and browser
clients have their own prerequisites and qualification lanes.

The archive has sorted entries, normalized ownership/modes/mtimes and a fixed
gzip timestamp. Repacking identical runtime inputs produces identical bytes.
This does not claim bit-identical compilation across different build machines.
The manifest records the actual compiler and source revision. `dependencies/ldd.txt`
records the build host's dynamic linkage; it is diagnostic provenance, not a
requirement to pin obsolete system security updates.

## Install on a fresh host

Obtain the archive and its trusted digest from the chosen delivery channel;
a digest shipped beside an untrusted archive does not authenticate its publisher.
Keep packages in a private operator directory. Install runtime dependencies:

```sh
sudo apt-get update
sudo apt-get install -y python3 libopus0 libssl3t64 ffmpeg
sha256sum --check connect-*.tar.gz.sha256
tar -xzf connect-<version>-ubuntu-24.04-arm64-<revision>.tar.gz
sudo python3 connect-<version>-ubuntu-24.04-arm64-<revision>/deploy/install.py --initialize
```

Use one exact filename for each command. The installer refuses a package that was
built for another processor. It also accepts an x86_64 package on an x86_64 host, but
`package-linux.py` builds only ARM64, and x86_64 is deferred. It checks Ubuntu/architecture,
all manifest paths/digests, required runtime libraries and the stopped service.
It creates a dedicated `connect` system account and does **not** start listeners.
It refuses existing release destinations and refuses initialization over state.

Installed layout:

| Path | Purpose / ownership |
| --- | --- |
| `/opt/connect/releases/<installation-id>` | Immutable binaries/notices; root owned |
| `/opt/connect/current` | Atomic symlink to the selected release |
| `/etc/connect/server.toml` | Canonical configuration; root:connect, 0640 |
| `/etc/connect/environment` | Optional provider secret injection; root:root, 0600 |
| `/var/lib/connect/installation` | Database, blobs, signing/trust material; connect, 0700 |
| `/etc/systemd/system/connect.service` | Service definition; root owned |

Fresh initialization creates a **local loopback** profile on UDP 4433. Its
initial operator credential and signing pin expire after 30 days. Enroll and
renew deployment credentials through the authenticated administration interface
before expiry. Protect `operator.toml` and its private key as credentials. Do
not copy operator credentials to application participants or browser clients.
The session rules come with the release: the server has them built in and accepts no
others. So the installer leaves `orchestration_model` out of `/etc/connect/server.toml`,
and an upgrade brings its own rules. The `connect.yaml` in the installation directory
is only a copy to read. An installation made before this repair stops at start with
`Open configured orchestration model`. Delete the `orchestration_model` line from
`/etc/connect/server.toml` and start it again. A backup made before this repair has
the same line in its `server.toml`: delete it from the restored copy.

The service account owns persistent state but cannot write the binary tree or
root-owned service/configuration. Back up the complete state and protected
configuration, not just the SQLite main file while WAL writers are active.

## Configure listeners, TLS and secrets

Review `/etc/connect/server.toml` before starting. Keep `database` under
`/var/lib/connect`, and use absolute certificate/private/signing paths. A remote
installation requires `network_profile = "remote"`, explicit bind addresses,
advertised secure origins/URLs and the appropriate listener configuration.
Plaintext application HTTP remains loopback. A TCP reverse proxy does not carry
native QUIC or WebTransport UDP. Configure firewalls for each actual UDP/TCP
listener; no firewall changes are made by the installer. Use unprivileged ports
(4433/8443, for example), or terminate externally on a separately configured
proxy. The shipped service has no privileged bind capability.

Replace the generated local TLS identity with the deployment certificate before
remote use. The native, HTTPS, WSS and WebTransport listeners share the configured
DER certificate and PKCS#8 private key. Keep the canonical server signing key and
its separately pinned public key distinct from TLS. Preserve peer trust and key
validity on rotation; never learn a new signing pin from an unauthenticated peer.
Use exact browser origins, not wildcards. Check the configured surfaces against
the [HTTP reference](developer/server-http.md), [canonical OpenAPI](../contracts/openapi-canonical-http.json) and [hosting guide](hosting/index.html).

For environment-backed secret references, create `/etc/connect/environment`
with `sudo install -m 0600 -o root -g root /dev/null /etc/connect/environment`, then
edit it as root. Use systemd `EnvironmentFile` syntax (`NAME=value`), without shell
commands or `export`. Include only names referenced by this installation's
explicit server policy. These values are not command-line arguments and are not
exported into backups. Reinject them independently on replacement hosts.
Provider endpoints/calls and model execution still require their named bounded
rehearsal authorization; installing the package does not authorize those calls.

```sh
sudo systemctl enable --now connect.service
sudo systemctl status connect.service --no-pager
sudo journalctl -u connect.service -n 30 --no-pager
```

`active` means the process started, not that every listener is ready. Wait for the
server's `ready transport=quic ... profile=connect/2` line, then connect with an
enrolled signed client on the actual advertised endpoint and perform an
authorized read. For remote deployments, run that check from a separate host.
A local loopback read or health endpoint alone is not a remote-client pass.
Do not upload raw journal logs, configs, tokens or private keys as evidence.

To renew the certificate pair that `connect init` or `connect setup init`
generated, run as the service's operator:

```sh
connect rotate-tls --config operator.toml --server-config server.toml --reload-pid "$(systemctl show -p MainPID --value connect)"
```

The command writes a new certificate and key at the paths that `server.toml`
names, tells that server process to reload (the same SIGHUP), and connects once
to see the new certificate served. It signals only the `connect serve` process
that holds this installation's lock and refuses any other number. No open
connection or running call is cut. While the server runs the command refuses
without `--reload-pid`, so that client files never trust a certificate the
server does not present yet; on a stopped server leave the flag out. Client
files in the installation directory trust the certificate file itself and need
no change. A copy of the certificate on another machine or in another directory
is not refreshed: replace it with the new `certificate.der`, or those clients
are refused. While it works the command keeps the previous pair beside the
files as `.previous` copies and removes them at the end. If it is interrupted,
run it again: when both copies are there it first puts the previous pair back,
the certificate and then the key. A left-over copy of the key alone means that
putting back was itself interrupted, and the next run finishes it. A left-over
copy of the certificate alone is removed because the pair in place is whole. A
server that is started or reloaded in the interrupted state and cannot load
the pair says that `connect rotate-tls` must be run again; a running server
keeps the pair it has.

The unit uses SIGTERM for graceful shutdown and a 45 second stop timeout.
`systemctl reload connect` sends SIGHUP to reload the configured TLS certificate
pair; it does not reload arbitrary configuration. Use a restart for other
configuration changes. Review failures before restarting repeatedly: systemd
limits restart bursts. Diagnostics: check path ownership, key validity, library
availability (`ldd /opt/connect/current/bin/connect`), exact configured ports,
firewall/proxy routing and the server's redacted error. Never solve a failure by
making `/opt/connect` writable to the service or disabling authentication.

## Stop, back up, restore, upgrade

Choose a backup parent under `/var/lib/connect` with mode 0700 so the service
account can create a fresh backup directory. Stop the service first: the canonical
backup command excludes live runtime and maintenance writers while it captures
one Store snapshot, its referenced blobs, TLS/signing files and the selected
operator's enrolled key/pin. Optional Vapi peer files and secret **references**
are included; ambient environment values and external keychain values are not.
Only a completely verified backup directory is published.

```sh
sudo systemctl stop connect.service
sudo install -d -o connect -g connect -m 0700 /var/lib/connect/backups
sudo -u connect /opt/connect/current/bin/connect backup \
  --server-config /etc/connect/server.toml \
  --config /var/lib/connect/installation/operator.toml \
  --output /var/lib/connect/backups/before-upgrade
sudo systemctl start connect.service
```

Copy verified backups to protected encrypted storage with the binary/package and
its digest. Do not expose them as CI artifacts: they contain credential material.
A missing manifest, bad hash, unsupported schema, unsafe path, symlink or missing
referenced blob is a refusal. Blob bytes must also match the database's recorded
size and SHA-256, including when a supplied manifest checksum has been changed.
Blob inclusion uses the recorded snapshot capture time so natural expiry does
not invalidate a stored backup. Restored live reads still enforce current expiry;
backup verification never renews file access. Backup requires a current administrator credential.
Restore does not renew expired credentials or server pins; renew before serving.

Restore only into a **new** directory, on a stopped host, using the matching
current-schema binary:

```sh
sudo -u connect /opt/connect/current/bin/connect restore \
  --backup /var/lib/connect/backups/before-upgrade \
  --directory /var/lib/connect/restored
```

Update the root-owned server configuration to the restored portable `server.toml`
with all four top-level file paths made absolute under `/var/lib/connect/restored`.
Also relocate any optional Vapi peer/reference file paths explicitly. Preserve
listener/profile settings and secrets; the restore command never silently changes
them. Reinject protected environment secrets. Start, wait for readiness and verify
with the restored enrolled client. Preserve the old state until verification;
never run the original and restored identity simultaneously on public endpoints.
Runtime restart recovery remains authoritative for uncertain operations; restore
does not replay calls or create replacement logical operation IDs.

Use only `connect backup` and `connect restore` to copy an installation. They mark
each copy, so messages still queued at the backup become uncertain in the restored
copy instead of being sent twice. A plain file copy (`cp`, `rsync`) put back over the
original carries no such mark and can send them again. Connect also cannot tell a
cloned disk or virtual machine from the original after a reboot, and a plain copy to
another disk can by chance look the same. If such a copy runs while the original runs,
it sends, dials and hangs up as the original. Start it only when the original is
stopped for good.

The same holds for a disk or virtual machine set back to an earlier snapshot. Its journal
lacks what happened since, such as an answered call, and Connect can't see that. If you
had to go back to a snapshot, don't start the server on it. Make a backup of its files with
`connect backup`, restore that with `connect restore`, and start the restored copy.

Never restore a hidden `.connect-incomplete-backup-*` file. A crash during a backup or
restore can leave one behind. It can still carry the mark of the original. Delete it.

A restored copy never dials, cancels or hangs up a phone call that the original
accepted, because the original may still be running it:

- A call still queued at the backup becomes `uncertain`. The copy did not dial it and
  the original may have. It does not block the Conversation, so a new call can start.
- A call already dialled at the backup still blocks its Conversation in the copy. The
  copy asks the provider for its state and releases it when the provider reports that
  it ended.
- A SIP leg already dialled at the backup becomes `uncertain`. Connect cannot ask
  about it, so it keeps blocking its Conversation until you release it.

At start the server logs how many unfinished calls and SIP legs another copy accepted.

### Release a call that still blocks a Conversation

A SIP leg, or a route call without a provider ID, can stay `uncertain` for ever in a
copy. While it blocks the Conversation, the Conversation can't be closed. `call_status`
and `sip_status` show `custody: held` while it does, and `custody: released` once it
no longer does. When you know
that the original server is stopped or no longer has the call, end the block with
`sip_release` or `call_release` ([fields](../contracts/connect-control-v1.md)):

- First make sure that nobody is on the call any more. A carrier or a provider can keep a
  call up, or a phone ringing, after the server stopped. Look in the carrier's or
  provider's console. Then set `call_over: true`. Without it the release is refused, also
  after a takeover.
- Set `original_stopped: true` and say in `attestation` how you know. Connect keeps the
  text and doesn't show it to other participants. After a takeover of this copy (below)
  you can leave out `original_stopped`, because the takeover already says it.
- You need the rights `operation.reconcile` and `operation.observe`. For a SIP leg you
  must be the person who dialled it or the other person in its Session. For a route call
  you must be one of the call's original participants. A delegated task can't do it.
- The call stays `uncertain`, because nobody knows how it ended. Connect sends nothing
  and never dials or hangs it up afterwards. The block does not come back, also not in a
  later backup.
- A call saved by an old version may not say which server accepted it. The release is then
  refused with that reason. If no server that may have accepted it still has the call,
  repeat it with `accepted_by_unknown: true`, `original_stopped: true` and `call_over: true`.
- A route call with a provider ID is refused, because the provider can still report how
  it ended.

This server can also leave a SIP leg of its own `uncertain`, when it crashes while the leg is
being dialled or ended. `sip_release` ends that block too:

- Set `call_over: true` and `without_ring_limit: true`, and leave out `original_stopped`,
  because no other server is involved. First check with the carrier that nobody is on the
  call any more: somebody may have answered before the crash.
- It works from about four minutes after the dial, when the phone should have stopped
  ringing. An earlier try is refused and says from when it can succeed.
- A leg that became `uncertain` in the running server is refused until the next start,
  because it may still report how it ended.
- A restored copy can do this only after the takeover below.

A first call or a phone move that a restart left `unknown` is released with
`operation.reconcile`. A restored copy refuses this until the takeover below, because the
original may still have the phone. After the takeover, check with the carrier before you
release it: the original may have connected the call after the backup, and the copy can't
know that.

### Take over the incoming calls

A restored copy shares the voice provider and SIP carrier accounts with the original,
so it takes **no incoming calls** until you say so. It does not search the provider,
does not register the SIP trunk and answers a SIP call with 503. Browser calls and
messages work. `connect restore`, the server log and `connect health` say this
(`restored-copy`). If the original no longer runs, incoming calls are being missed.
Also a restore on the same server after a crash needs the takeover, and so does an
installation that was moved to another disk or got another file owner:

```sh
# On the original's server, if it still exists. After a reboot an enabled service
# would take the same calls again.
sudo systemctl disable --now connect.service

# On the restored server, stopped.
sudo -u connect /opt/connect/current/bin/connect provider-takeover \
  --state /var/lib/connect/restored --original-is-stopped
```

Connect cannot check that the original is stopped. **Never start the original again**
after a takeover: both would take the same calls. The command records the takeover in
this copy only and a second run changes nothing. A backup restored later needs its own
takeover. If the original was itself a restored copy, the takeover speaks for the server
before it too, so make sure that every earlier one is stopped.

After the next start the copy takes calls that ring from the moment of the takeover.
It can also hang up a call that the original accepted and the backup contains, each
time only after the provider reports that this call is live. A provider call whose
Session is no longer live is ended this way at start, as after any restart. The copy
still never dials or sends what the original had queued. A SIP leg cannot be read, so it
stays `uncertain` and blocks its Conversation until you release it.

Connect does not show calls that the original took or dialled after the backup. Look
for live ones in the console of the voice provider or the SIP carrier and end them
there. Without a takeover this is also the only way to end the original's calls: an
end request to the copy is refused with `provider-uncertain`.

To upgrade, stop and take a verified backup, then run the **new** package's
installer without `--initialize`. It installs a new version and atomically selects
it while preserving configuration, state and injected secrets. Start and repeat
signed client/readiness checks. Retain the old binary with its verified backup.
An incompatible schema is a refusal; initialize a new state path deliberately.
Do not point an older binary at state touched by a newer binary or automatically
roll back after a failed start. There is no historical schema converter or
compatibility/downgrade path in this pre-alpha installation. That includes v0.1:
initialize a new installation and keep v0.1 state with its own binary.

## Verification boundary

`scripts/check-linux-installation.py` exercises the package on a disposable native
Ubuntu 24.04 systemd host: install, signed remote-profile client in a separate
network namespace, graceful restart, upgrade activation, stopped backup, restore
and secret/configuration preservation. It then removes only its own installation
roots and freshly initializes the current package, verifies a new empty state,
performs a signed mutation/read and checks the actual running binary and source
isolation. Pre-existing installation paths and any pre-existing unit are refused
before the rehearsal starts. It uses synthetic identities and local
networking only. Raw state/logs remain under ignored `.local/`. Its curated report
must identify source/package digests and the actual assertions before G6-056 can
be marked complete. Browser/media qualification remains G6-054.

To qualify the upgrade, give the check two packages that were built from two
different commits: `--package` with the older one and `--upgrade-package` with
the candidate. Without the second package it reports the upgrade as not run and
does not pass. Both commits must use the same database schema.

A run leaves its installation in place, and the next run refuses to start. Run the
check once with only `--archive-previous`. It moves the earlier run and its
installation into a dated folder under `.local/`, and deletes nothing. It refuses
while the service is running or restarting, and when `.local/` is on another
filesystem than the installation. The system user `connect` stays, and the next
report says so and names the earlier runs. Use a fresh host for the qualifying run.

The [current operations guide](operations/README.md) adds original-operation
reconciliation, scoped credential rotation, explicit fresh-state reprovisioning,
retention and the [breaking changes since v0.1](releases/gate-6-draft.md).
