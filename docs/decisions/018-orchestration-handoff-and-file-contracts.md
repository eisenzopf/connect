# Decision 018: orchestration handoff, publication recovery and file references

Date: December 2, 2026 (America/Los_Angeles).
Status: **Owner-approved design decisions. COS-01 contract specifications reviewed for implementation.** See the [implementation entry package](../developer/orchestration-readiness/README.md) for the governing schemas, bounds, examples and review receipts.

The owner approved the three recommendations after their walkthrough:
“lets go with your recommendations and record them in our docs”.
This records that approval; it is not a request to choose these approaches again.
The implementation, runtime qualification and separately authorized matrix remain
pending. No runtime behavior or gate acceptance threshold changes in this commit.

The [architecture design](../developer/connect-voip3-uctp-design.html#decisions)
and [single verification ledger](../developer/connect-orchestration-state-machine-plan.json)
retain VC-D03, VC-D04 and VC-D08 as the stable decision IDs.

## VC-D03: overlapping receiver handoff

**Approved:** retain the incumbent while an authorized replacement prepares its
transport/codecs and privately decodes the required media. Use exact connection
and stream generations for readiness. At one ordered boundary, compare current
authority and publish the replacement, installing the bounded old receive-only
drain at that same cut. Retire the old receiver on successor takeover evidence
or the fixed permitted limit, capped by grant expiry/shutdown. Actual revocation
stops the affected route immediately.

An authorized overlap between receivers is distinct from duplicate packet
acceptance or competing public source publishers. Preserve one selected public
source owner and deliberate local output selection. Do not freeze the old video
feed to establish a final ordinal before the replacement is ready. Version the
changed readiness/release profile; do not silently reinterpret the existing
WebRTC video-only cue as audio or SIP playback authority.

Each adapter reports evidence it actually possesses. Browser decoding and
presentation are distinct observations; SIP packet delivery cannot pretend to
prove audible playback. No unconditional simultaneous promise of zero audible
overlap and uninterrupted playback across devices is made under message loss.

**COS-01 must specify:** profile identifier/version and payload fields; exact
source/receiver/generation correlation; required audio/video readiness per
supported adapter; overlap duration and caps; expiry, cancellation and failure
outcomes; stale-frame and privacy rules. No numeric limit is newly approved here.

**Required proof:** delay/fail replacement milestones while old media continues;
verify normal takeover; inject stale media, lost cues, duplicates and revocation;
prove bounded overlap, exact withdrawal and joined retirement.

## VC-D04: recover notification of one exact route publication

**Approved:** reserve a bounded runtime outbox owned by the original physical
operation before publication. Retain the immutable publication identity and
endpoint/generation binding. Recover lost delivery by notifying the endpoint of
that same publication, using valid current authentication and duplicate handling;
never repeat the physical switch merely because its notification was lost.

Define an explicitly negotiated typed receipt bound to the exact publication.
The physical switch, receipt of its notification and actual presentation remain
separate facts. A generic acknowledgment or final database operation status does
not become playback authority. An expired envelope is not replayed byte-for-byte;
a fresh envelope still refers to the original logical publication.

Notification recovery and admitted media continue while terminal SQL settlement
is held. Current local authority/generation fences still apply, without acquiring
the held signaling/Store owner. Revoked or retired targets cannot recover access.
Runtime notification custody does not replace durable crash reconciliation of
the original operation and physical witness.

**COS-01 must specify:** receipt/payload schema and negotiation; identity and
correlation fields; acknowledgment meaning; duplicate rules; bounded retry/outbox
lifetime and capacity; expiry outcomes; durable crash and uncertain-cut recovery.
No arbitrary retry count or new generic envelope meaning is approved here.

**Required proof:** publish, hold terminal SQL, drop the first release notification,
then recover original selection and fresh media without a second switch. Test
revoked/stale targets, duplicate receipts, expiry and restart uncertainty.

Both handoff decisions concern transition boundaries. Neither adds per-packet
signaling acknowledgments, database reads or statechart execution.

## VC-D08: stable authorized Artifact references in rich Messages

**Approved:** retain stable Artifact references in Messages and obtain a separately
authorized retrieval path when needed. Keep full typed MIME/encoding/attachment/
reply/history/receipt semantics through the public SDKs. Upload and verify bytes
before a Message references the Ready artifact. Message visibility and file
access retain distinct, explicitly enforced audiences and lifetimes.

An Artifact remains supporting storage, not a seventh primary communication noun.
Copying a link or sharing Message history must not implicitly copy file access.
Expiry/deletion makes future retrieval explicitly unavailable; previously
downloaded bytes cannot be recalled. Bulk transfer, verification and cleanup run
outside realtime media workers and short control decisions.

This selects Connect's stable-reference approach over literal mandatory attachment
URLs from the upstream baseline. It does not falsely mark U6-REQ-0152/0154 satisfied:
COS-01 must record the approved profile resolution and update the normative
ledger, schemas, API documentation and fixtures together. Do not add arbitrary
URL fetching or restore retired APIs to imitate draft examples.

**COS-01 must specify:** exact attachment fields; `include_attachments` behavior;
protected retrieval endpoints and authorization; typed SDK projection and
capability differences; retry/integrity rules; unavailable-content presentation.
The precise history-flag behavior and endpoint version remain to be specified;
this approval does not assert that today's inconsistent behavior is correct.

**Required proof:** typed round trips through public SDKs, interrupted upload
recovery without duplicate bytes, unauthorized-file refusal, explicit expiry,
and fresh audio/video under concurrent slow transfer, hashing and cleanup.

## Approval, specification and verification are separate

The ledger records owner approval for all three choices and records the independent specification reviews separately. Completing that work within the approved
direction does not require asking the owner to choose the same strategy again.
Material changes to approved semantics or acceptance criteria require an explicit
new decision. Independent contract review and implementation evidence remain
required; approval itself is never a test pass.

Gate 6 remains the governing product/acceptance scope. This decision neither
requalifies historical Gates 1–5 nor closes G6-058 or G6-094. Follow the existing
[gate impact and proof workflow](../developer/connect-orchestration-verification-guide.md).
