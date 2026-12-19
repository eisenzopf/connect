# Runtime and storage boundary exceptions

Status: current list, December 13, 2026. Companion to the [session runtime design](connect-session-runtime-proposal.md) and the [connect-durable schema](connect-durable-schema.md).

**Rule (owner, December 12, 2026).** The session runtime keeps live state in memory only. Durable storage is a separate subsystem (`connect-durable`), and the service wires the two together. Every exception to this separation is listed here with its reason and the condition that removes it. Nothing is excepted silently.

New entries take the next free number. A number is never reused, so earlier briefs that cite an entry by number stay correct.

## Entries

1. **Start-up recovery.** After a restart the service reads the durable store's unfinished operations and effect attempts and closes them out as Interrupted, Failed (expired) or Unknown. This is recovery only. No live decision reads the database.

2. **Transition period.** Commands that have not switched still run on connect-store's old path. Each command leaves this list when it switches and its old code is deleted.

   Still on the old path until their command switches: `native_consultation_joins` (third-party joins), `native_consultation_legs`, `sip_consultation_reservations`, `initial_telephone_private_acceptances` and `private_provider_contexts`.

   `credential_key_owner_required` guards a durable record. It moves into connect-durable's key writer when the credential family moves.

3. **Conversation activation load** (ruling, December 13, 2026; separate from start-up recovery). One read per conversation, made when its first live Session is admitted. While the conversation is loaded, its owner is authoritative. The service reads through connect-durable and hands the runtime plain values.

   Conditions:
   - Register, then read, under a per-conversation lock. A second admission while loading joins the same load; there is never a second read beside the first.
   - Intents carry the expected revision, and connect-durable refuses stale ones. The owner then fences itself and reloads.
   - Unload only after the writer has confirmed every intent.
   - Admin removals and revocations arrive as priority owner commands.
   - A slow or failed load refuses the admission by its deadline. There is no retry loop.
   - Size is bounded (members, roles, pending invitations), with stated limits.
   - Single host until a cross-host ownership lease exists.

   Membership, invitations and credentials are durable records, not live state. Every change goes owner, then durable intent, then the single durable writer. The owner unloads when the last Session ends. Eager start-up loading is not used because it does not scale to carriers. No other path may write participants: provisioning and administration go through the owner, or through the durable writer when no Session is live. Revocation of a credential or identity always goes through the runtime's credential index on a priority lane.

4. **connect-durable in-memory state** (schema v3, December 13, 2026; replaces the v2 entry). There is no name interner and no conversation revision cache. Provisioning writes `tenant_k` and `principal_k` once, and the runtime passes integer keys. Membership writes run the conditional update first:

   ```sql
   UPDATE durable_conversations SET revision = revision + 1
   WHERE conversation_k = ? AND revision = ? AND tenant_k = ?
   ```

   That is two statements on every path. The row is read only when the update changes nothing, to answer NotFound, Forbidden or Stale with the current revision. `Durable::release` and `Pin` are removed. The only map is per-tenant counts (operations and deliveries), rebuilt at open from closed-period totals plus a scan of the current period, and undone with a rolled-back job. Server-issued IDs need no map: the external ID is the keyed-permutation encoding of the integer key.

5. **Live Call-ID index and key-block counters** (runtime). The Call-ID index covers live calls only. `conversation_k`, `session_k` and `call_k` are handed out in durable blocks of 2^20, with one durable block-reservation write per block; a restart skips to a fresh block. External IDs encode keys with a keyed permutation under an installation secret.

6. **Journal during the transition** (ruling, December 13, 2026). The journal is shared by every command, so it moves as its own step, writer and all readers at once, after connect-durable v3 lands. Until then, switched commands append through connect-store's single journal writer (`journal_append`) inside the durable sink, so there is one journal and one writer. connect-durable's journal module stays unused until the move.

7. **`store-projection` runtime feature** (transition). The service grants Session permits for joins that still go through the old Store path, until joins move to the membership owner. It must never re-grant a revoked participant. It is removed when the sessions and membership command switches. `tests/boundary.rs` in the runtime fails if anything other than the service projection calls `Session::project_permit`.

   Condition from adversarial validation: a Store-side member removal does not notify the runtime. The projection is safe only while the Store packet check in `established_native.rs` (`owner_fences`) remains. Close the gap, either with a removal notice to the runtime or by moving to `SessionMembership`, before that check is deleted.

8. **Assistant receipts** (transition). The Store still writes one receipt row at acceptance, plus its audiences and the pending journal fact. Receipt state is filled from connect-durable (`context_deliveries.operation_id`). Removed when receipts and the journal move. Integration note: the service must open `Durable` exactly once; the assistant path and the replace switch each open it today and must be merged to one.

9. **Journal period close** (connect-durable v3). This is a coarse retention-schedule call, not per-request work. Either the service calls `Durable::close_period` on its retention schedule (for example daily), or the writer closes the period itself when it reaches `Config::period_rows` journal rows. That is a size threshold, with no clock. Closing writes per-tenant totals from the writer's in-memory current-period counts, with no scan: 8 statements and about 510 VM steps for 3 tenants at any period size. A failed close at the threshold is logged, counted (`Durable::period_close_failures`) and retried one threshold later, and writes continue. `drop_period` drops the oldest closed period's tables whole. There is no timer in connect-durable.

10. **SIP transition** (December 13, 2026).
    - (a) Other participants' media policies, for the parties receiving the phone's audio, still read the Store until their own commands switch (native offer and replace).
    - (b) Consultation legs and DTMF stay on the old path for the initial-telephone switch and follow as the next SIP step.
    - (c) The runtime leg is placed after Core prepares the call, when the Call-ID is known, and before the INVITE. The INVITE still waits for the effect-begin write.

11. **Telephone durable binding** (transition, December 12, 2026). Until the conversation owner assigns `conversation_k` and `session_k` (entry 3), the durable telephone path takes a fresh `conversation_k` and `session_k` per leg from runtime key blocks. `tenant_k` and `principal_k` are read, or provisioned once, in the accept transaction until the credential binding carries them. It holds only live legs' write handles (Accepted token, effect key, answered call) and drops them when the leg is done. No row content is kept.

    The connect-durable ID secret is generated once when the installation is created (`connect_service::provision_id_secret`, called by `init`, canonical `init` and the ephemeral bootstrap). It is stored as `durable-id.secret` (32 bytes, mode 0600) beside the installation's private keys, never in the database or logs, and loaded at every open. A missing, short, group- or other-readable, or all-zero secret refuses the open, so IDs issued before a restart decode after it (test `an_id_issued_before_reopen_decodes_after_reopen`). Installations created before this change have no secret and refuse the durable open until one is provisioned. This is acceptable pre-alpha because only the runtime telephony path opens it.

13. **Durable journal reference to `conversations`** (transition until the journal and conversations move to connect-durable; December 18, 2026). `durable_operations.journal_conversation_k` is a foreign key to `conversations.conversation_key`, an explicit `INTEGER PRIMARY KEY` that connect-store owns in the same database file. Foreign keys are on for every durable connection, so a finish cannot journal against a missing conversation, and the explicit key survives VACUUM and table rebuilds. connect-durable's own tests create a stand-in `conversations` table. Entry 12 is the provisioned endpoint read; entry 14 is the SIP leg read admission.

## Rulings

**No run-time reads of durable state** (December 13, 2026). The runtime's `InspectReservation` is removed. The ordered writer's completion report says how `RecordIntent` ended, and a crash is covered by recovery.

**Binding state** lives on the owner's entries through one shared `Binding`: identity, tenant, credential, key, device, source lease expiry, resources and preparation ID. A runtime index from credential, key and device to connections provides revocation fencing. Lease expiry is a scheduled deadline that fences.

**Capacity.** `terminal_reserve` and quota accounting are the runtime's in-memory `capacity` module, per tenant.

**Metrics, not durable state.** `decoded_audio_observed` and `media_failure` are metrics and evidence.

**SIP** (December 13, 2026).
- (a) Media permission for a runtime SIP leg is the runtime Session gate (a permit decided by direction), with no Store read per packet.
- (b) Switched telephone commands are accepted in connect-durable v3 through the durable sink, never in connect-store.
- (c) Telephone transfer switches with the replace path, not at `install_initial_telephone_host`.

**Client reads for switched commands** (December 12–13, 2026). Runtime paths make no Store writes. A switched command's live connection state in snapshots is served from runtime memory. Its operation get, update and cancel are served from connect-durable, through one shared operation-read dispatch keyed by the operation's owner, with one `Durable::open` in the service. Replace, SIP and assistants converge on that dispatch at integration.

**ID-codec secret and unswitched `session.invite`** (on entry 11, December 13, 2026).
- (a) The ID-codec secret must not be random per process; IDs issued before a restart must still decode. See entry 11 for how it is stored.
- (b) `session.invite` is an unswitched sessions command (entry 2). Its operation is finished by its own Store path through the single writer, triggered by the runtime leg's answered or ended outcome. The runtime leg itself writes no Store rows. This goes when sessions switch.

## Parked work

- A Store-resident Session owner inside connect-store, with its regression fix: parked, kept for reference only.
- Writer-guard permit tuning: stopped. Its triggers are deleted with the old paths.

## Switch acceptance criteria

Each command switches only when its strict tests pass with no ignored tests.

| Command | Criteria |
| --- | --- |
| `connection.offer` | F1: a retry after a lost answer gets the original's answer. F2: a cancel before confirmation finishes once, with no lingering Unknown. F3: an unconfirmed offer after restart is failed/interrupted or Unknown. Record the media gap during signalling (old path 22–70 ms). |
| `connection.replace` | Includes two strict tests: no preparing status before the allocation is accepted, and a cancel replies only "cancel requested" and finishes cancelled. A restart retry checks the record ID. |
| Sessions and membership | Invited and accepted Sessions end at restart. Removal rule (owner, December 13, 2026): five strict tests, including that a guest removing the owner, a guest removing a guest and a manager removing the owner are refused at the switch. The role name is `manager`. |
| Handoff | Revoking the submitter after acceptance settles the handoff or return instead of leaving it stuck Accepted. Revoking the customer leaves the private consultation open. A public API adds a human consultant's private audio (the Store-call helper moves at the switch). Old-path maximum media gap 59 ms. |
