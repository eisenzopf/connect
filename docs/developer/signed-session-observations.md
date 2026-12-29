# WIRE-065 · Signed Session observations

**Decision requested.** Keep the signed feed disabled in v0.1.1 unless the owner
approves a dedicated Session opt-in and the delivery checks below pass. A
reader's permission to fetch observations does not establish consent to receive
transcripts on every device. A request to receive observations cannot authorize
recording, provider capture or a larger audience.

## Current boundary

| Authority | What it establishes |
|---|---|
| [VoIP 3 ownership](connect-voip3-uctp-design.html#nouns) · [TX-022](validation/storage.html#TX-022) | The Session owns the source and appearance. Reading an observation changes no domain state. No YAML transition, operation ID, journal append or Message is needed for delivery. |
| [C006-005](validation/contracts.html#C006-005) · [events](../../contracts/connect-events.md#transient-observations) · [C001-003](validation/contracts.html#C001-003) | The provider route establishes attribution. An action proposal grants no authority. |
| [WIRE-065](validation/wire.html#WIRE-065) · [C163-166](validation/contracts.html#C163-166) | The [v2 schema](../../contracts/schemas/uctp-envelope-2.schema.json) recognizes a server observation. The vector tests syntax only. The [signed reader](../../crates/connect-service/src/canonical_subscriptions.rs) rejects a Session ID on a conversation subscription. |
| [C002-005](validation/contracts.html#C002-005) · [application reader](events.md#transient-observations) | Rust, Python and TypeScript can request a bounded page. The [Store](../../crates/connect-store/src/events/observations.rs) checks the reader, original audience, source and cursor. A returned page is neither a signed subscription nor a lease to write buffered data later. |

There are two missing decisions. No signed command selects the feed. Also the
[provider worker](../../crates/connect-server/src/agent_observations.rs) emits
[Agent observations](../../crates/connect-protocol/src/events/agent.rs), which
can contain provider session IDs, tool results, gaps or status. The wire permits
only transcript, speech and action-request. Serializing the application object
into the open `data` field would disclose more than the wire contract specifies.

## Proposed decisions for review

1. **Explicit opt-in.** Add one dedicated signed Session read with required
   `cid`, `sid`, an explicit nonempty selection of kinds and a bounded lease.
   Give it its own registered command and typed SDK method. Never interpret
   `conversation.subscribe`, extra fields, membership, media readiness, an
   application page or a wildcard grant as that request. The user must be able
   to stop the feed immediately. Bind cancellation to the physical peer and
   original signed request. Do not expose a bearer HTTP push route.
2. **Eligible readers.** Require the `uctp:session` floor, `session_get` and
   `session.observation` on the current credential, current accepted Session
   participation, original Session access and the exact participant and
   membership epoch in the source's frozen audience. Enforce both parties'
   recipient ceilings and any private consultation restrictions. Keep private
   and work-bound sources excluded until equivalent scoped authorization is
   proven for the final write. A conversation subscription has its own floor.
3. **Source and projection.** Use only the server-held
   [provider source](../../crates/connect-service/src/assistant_observations.rs).
   Require its live owner, publishing credential with `session.observation.publish`,
   endpoint, exact Connection generation, current membership and capabilities.
   Reuse the Store's checks for cross-owner publishing. Derive `cid`, `sid`,
   `connid`, participant, source and correlation from that route. Correlate each
   signed frame to the original opt-in via `in_reply_to`. Require a closed
   projection with observation ID, source epoch and generation, observed time
   and completeness. Allow only the selected kinds and the following content.

   | Kind | Eligible content |
   |---|---|
   | Transcript | Authorized text, turn and fragment when known, explicit interim, final or incomplete status. A provider speaker role cannot identify a human. |
   | Speech | Verified started or stopped state and available turn. Missing speech proves nothing. |
   | Action request | A requested phase, declared action, provider call ID and bounded untrusted arguments. Never forward a result as a request or execute it. |

   Omit raw provider references, private memory, work bindings and undeclared
   fields. Report unavailable or incomplete authorized data explicitly. Never
   truncate or guess missing attribution.
4. **Delivery.** Start at opt-in with no backlog. Arm a bounded in-memory
   receiver before sampling the start sequence. Wake on publication, loss,
   authority change or the actual deadline. Hold no readers while idle. Queue
   references only, capped at 256. Before writer submission validate the
   original binding, source and recipient against current revocation witnesses
   under one delivery lease. Discard stale work without flushing after withdrawal.
   No per-recipient SQL, durable receipt, timer polling or transient replay.
5. **Expiry and loss.** End at the earliest of credential or key expiry,
   30 seconds, explicit cancellation, removal, peer retirement or Session end.
   A successor credential, device, membership epoch or process needs fresh
   opt-in. Invalidate a withdrawn source immediately. Signal authorized loss
   through a signed incomplete boundary while still permitted, otherwise
   disconnect. Never expose hidden-source counts, route changes or gaps.
   Restart loses all leases, queued content and cursors for this feed.

## Verification before enabling

The [signed refusal test](../../crates/connect-server/tests/support/subscription_rights.rs)
uses the real listener and an accepted Session. It checks live and finite SID
assertions against both an existing and an unknown Session, an inbound provider
claim, and a subsequent valid conversation snapshot on the same peer.

Linux selector for the `gate6_canonical_runtime` test binary
is `subscription_rights::signed_conversation_read_cannot_open_or_publish_session_observations`.
This countertest cannot qualify a producer or consumer.

After approval update the event and UCTP contracts, schema, vectors, upstream
patch and source lock, SDK inventory and master links together. Require Linux
evidence for delivery of all three kinds from the actual provider route, exact
signed correlation and typed SDK decoding. Withhold one permission at a time.
Pause a queued write and revoke each side, replace a source generation, remove
and readmit a member, then verify no private bytes cross the fence. Exercise
hidden-source overflow, authorized loss, expiry, cancellation and restart.
Measure zero transient writes, SQL statements, trigger work and VM steps on the
mounted delivery path and report elapsed time. Preserve independent review and
keep WIRE-065 open until those checks pass.
