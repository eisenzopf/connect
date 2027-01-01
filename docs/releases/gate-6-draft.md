# Breaking changes since v0.1

This page lists what changed for applications and operators. It is not a release
announcement: published versions are on the [releases page](https://github.com/eisenzopf/connect/releases).
The current source uses `connect/2` and its own database schema. The packages are
`@rudeless/connect` and `rudeless-connect`; their version is in each package's manifest.
The generic CLI result wrapper is `connect-control/1`; native signing and trusted
provisioning retain their separately declared `connect/2` profiles.
This page records no acceptance and no test result.

- Signed canonical commands use enrolled Identity/Device/key bindings and pinned
  server signing trust. Ordinary SDK, HTTP and protocol responsibilities share
  the current service/store; unsupported profiles refuse explicitly.
- Mutations preserve caller-owned logical operation IDs across uncertain delivery.
  Current authorization applies before replay. Journal state is authoritative;
  notifications and local app progress are hints. Stored completion cannot revive
  a physical peer or manufacture provider settlement.
- Scoped `issue`/`issue-resume` installation replaces the old generic single-file
  issuance interface. Trusted provisioning and revocation use explicit protected
  HTTP configuration, current administration and immutable operation IDs. Browser
  clients receive only their needed capabilities.
- Current backup/restore captures one stopped database/blob snapshot with selected
  TLS/signing/native recovery assets. It refuses unsafe, incomplete, corrupt,
  unsupported or occupied destinations. Ambient secrets and every client-owned
  private Device key are not exported by a server backup.
- Existing historical state is preserved with its matching binary. The current
  runtime does not migrate historical schemas, support old clients, downgrade
  state, silently reset data or automatically redial an uncertain external effect.
  Deliberate reset initializes a new path and requires explicit reprovisioning.
- Operational diagnostics enforce separate global observation authority, expose
  actual resource owners and explicit unavailable observations, and keep admission,
  idle expiry and drain bounded. Resource samples are scoped measurements, not a
  remote deployment or capacity/performance claim.

Known limits of this candidate:

- A person can join a private consultation only over native QUIC or WebTransport.
  Over any other transport the server refuses the join.

Use the [operations guide](../operations/README.md) for current commands and
failure/recovery procedures. The [v0.1.1 page](v0.1.1.md) records the checks on
development revisions and the checks each release still needs.
