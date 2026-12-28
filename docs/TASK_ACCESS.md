# Install a local task grant

> **Current server:** `connect task-access issue`, `resume`, `revoke` and `export-native` take the developer's application file (`<name>.application.toml`) as `--config`, and `export-native` writes an application file for the grant.
> A client file of the 0.1 server is refused. Where this page shows another file, it describes 0.1.

This is the optional narrow-delegation interface. Routine agent communication
uses [one regular agent credential](AGENT_ACCESS.md) across its authorized
conversations. Task IDs can track work without an additional grant. Existing
scoped installations preserve their original recovery rules.

Developer setup creates a task through the public SDK or JSON CLI under a
currently authorized application credential. Use that credential to issue a
narrow grant for the task; give the model only the resulting protected host
connection. The model tool catalog does not expose issuance or refresh.

Enable an independent local MCP listener in the server configuration:

```toml
[mcp]
bind = "127.0.0.1:8193"
```

Start the application HTTP facade separately from any provider callback ingress:

```sh
connect serve --config .local/install/server.toml --http-bind 127.0.0.1:8194
```

Check `connect serve --help` for the current command options. Keep all backing
credentials and grant exports under your protected `.local/` installation.
Create `issue.json` with an existing task ID, a stable installation request ID,
concrete host-session identity, an allowed operation subset and an absolute Unix
expiry no more than five minutes ahead:

```json
{
  "profile": "connect-task-access/1",
  "command": {
    "action": "issue",
    "request_id": "install-review-task-1",
    "definition": {
      "task_id": "REPLACE_WITH_EXISTING_TASK_ID",
      "binding": {
        "kind": "host_session",
        "adapter": "connect-local-host",
        "external_id": "review-session-1"
      },
      "operations": ["history", "send"],
      "expires_at": 0
    }
  }
}
```

Replace the task ID and expiry before issuing. Both operations must be inside
the task's own scope; the task must belong to your authenticated principal.

The optional `task_cancel` operation is excluded from this example. To expose
`connect_task_cancel`, explicitly include it in both the task's original scope
and the issued grant, using a current SDK and parent credential authorized for
task cancellation. Other permissions never imply it. The tool can cancel only
its bound task and immediately invalidates all grants for that task. Retain its
request ID and reason before calling; if the acknowledgement is lost, the
developer can inspect the original receipt through the separately protected
owner interface. A denied follow-up on the cancelled grant is expected and
does not justify refreshing it. The conversation and sibling tasks remain
available; dispatched provider effects cannot be undone by cancellation.

```sh
connect task-access issue --config .local/install/developer.toml \
  --http-address 127.0.0.1:8194 --input .local/issue.json \
  --output .local/review-grant.json
```

The CLI saves pending intent first, then exports the credential with private
file permissions. It never prints the bearer. If delivery is interrupted, use:

```sh
connect task-access resume --config .local/install/developer.toml \
  --http-address 127.0.0.1:8194 --grant-file .local/review-grant.json
```

Resume preserves the original ID and expiry. An already-issued file is simply
reported as saved, without a fresh authority check or renewal. Use a new request
ID and output file for explicit refresh. Revocation uses the non-secret grant ID:

```sh
connect task-access revoke --config .local/install/developer.toml \
  --http-address 127.0.0.1:8194 --grant-id REPLACE_WITH_GRANT_ID
```

The exported bearer connects its installed task to `/mcp` on the MCP port.
Another task has its own grant; revoking one does not change another's authority.
The delivered [Codex host adapter](CODEX_TASK_HOST.md) installs the skill and
connection, preserves exact sessions and supports protected renewal. Current
source-linked qualification is tracked in the
[Gate 4 plan](connect-gate-4-implementation.html).

## Codex workflow export

The developer-only `export-codex` command converts an already-issued Native or
HostSession grant into a fresh private directory. The parent directory must
exist. It embeds the Connect skill and its references; it needs no repository
checkout at runtime and does not modify global Codex configuration.

```sh
connect task-access export-codex --grant-file .local/review-grant.json \
  --mcp-address 127.0.0.1:8193 --output .local/codex-review
```

`task-grant.json` retains the original issuance intent and bearer with private
permissions. `install.json` contains non-secret binding metadata and skill
digests. `mcp-override.txt` holds a per-run Codex configuration override using
the `CONNECT_TASK_GRANT` environment reference; it contains no bearer. Existing
directories are preserved, including interrupted exports. The manifest is
written last; a directory missing it is incomplete.

This is local export, not binding registration, refresh or proof of current
server authority. Provider grants require their verified adapter and cannot be
converted. The host must supply the retained bearer through its protected
environment, and MCP still checks current task, parent and grant authority.
The packaged `run-codex` launcher retains the exact session ID and original
launch intent. The [Codex host guide](CODEX_TASK_HOST.md) links both scripted
runtime qualification and actual-model journeys on the installed 7edb1b1
candidate. Those journeys load the supplied skill, share drafts, resume the
original sessions after restart and answer independent incoming contact.
Export alone does not establish those behaviors. Whole Gate 4 acceptance still
requires the remaining regression and source reconciliation in the numbered plan.

For an existing Codex installation, issue a fresh grant with a new issuance ID
and expiry, retaining the exact task, binding and operation list. Then use
`connect task-access renew-codex --installation DIRECTORY --grant-file FILE`
to adopt it under the host lock before explicit resume. This keeps the saved
session and interrupted intent intact. It does not give the host a backing
credential or make the original expired grant usable again. The
[renewal guide](CODEX_TASK_HOST.md#credential-refresh-and-failure-behavior)
records protected renewal, exact-session continuation and the host's limits.

## Native SDK and JSON CLI

For native SDK use, issue a binding with `"kind": "native"`. HostSession and
provider grants cannot be converted into native SDK authority. Export the issued
file into a fresh private client configuration:

```sh
connect task-access export-native --config .local/install/developer.toml \
  --grant-file .local/native-grant.json --output .local/model.toml
connect request --config .local/model.toml --task-id TASK_ID \
  --envelope < .local/task-request.json
```

Export replaces the parent token with the Native bearer, retains the local endpoint,
trust material and identity metadata, and preserves existing output files. This
local conversion never contacts the server, refreshes a grant or proves it is current.
The server checks expiry, revocation, task and parent authority on authentication,
each task command and replay. Keep the grant file and exported config private.

Rust can build the same intended protected configuration with
`ClientConfig::with_task_grant(&protected_grant)`. Give Python/TypeScript NativeClient
that configuration path; explicit HTTP clients receive only the Native bearer.
Call `negotiate_task(task_id)` / `negotiateTask(taskId)` before task commands; this
reads the exact bound task without requiring directory/resolve permission.

Native grants enter the task facade: use `task(Invoke { ... })` for permitted
communication operations. An unwrapped `send`, history read or administrator
operation cannot borrow the parent's permissions. Keep logical mutation IDs and
inputs across reconnect/refresh; replay cannot revive cancelled or uncertain work.
Native audio and artifact access use the task-bound resource paths described in
the [SDK guide](SDK.md). The [native media audit](evidence/gate-4/native-task-media.json)
and [native artifact audit](evidence/gate-4/native-task-artifacts.json) record
current-authority and restart/replay checks. These operations require their
explicit task permissions; they never inherit the parent credential’s access.

[Protected exchange contract](../contracts/connect-task-access-v1.md) ·
[Task contract](../contracts/connect-task-v1.md)
