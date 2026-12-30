# Original public video B wire and HTTP status contract

This is the closed optional WebRTC target contract. Implementation and runtime
qualification remain separately recorded in Gate 6; this reference grants no
media, native custody or publication permission.

`webrtc_video_receive_reservation` is the original server-created Intent:
`profile: connect/webrtc-public-video-reservation/1`, `phase: intent`,
`reservation_id`, `nonce`, `preview_stream_id`, `preview_role: receive`, and
`public_stream_id`. A and B IDs are distinct and match the one frozen original
A publication/B receiver mapping. No transport identity, cut, readiness count,
JS track ID or authority field is allowed in Intent. The supported target uses
three roles: audio sendrecv, A sendrecv (camera plus private preview), B recvonly.
The original actual peer/offer owns all three MIDs; echo alone enables nothing.

Current-authorized original `operation.get` may expose that Intent plus
`webrtc_public_video_phase`. The closed phase profile is
`connect/webrtc-public-video-phase/1`. Every phase carries original reservation,
operation record/logical operation, target connection/generation and binding.
The binding fields are `stream_id`, `preview_stream_id`, actual ASCII `mid`,
`stream_generation`, opaque `physical_writer_incarnation`, independent
`connection_generation`, `primary_ssrc` (zero valid), `payload_type` (0..127),
`clock_rate_hz: 90000`, `codec: vp8`. Native pointers/owners are checked separately.

| Phase | Additional closed fields | Required original runtime boundary |
| --- | --- | --- |
| `negotiated-never-fed` | none | Actual original reserved B binding, never fed |
| `cut-bound-post-f` | opaque `source_cut_id`, `public_readiness` | Original warmup anchor and its guarded B receiver |
| `decoded-ready` | same cut and challenge | Complete keyframe submitted beyond the warmup anchor, signed B decoder and private paint readiness, and original lease |
| `activated` | same cut and challenge | Same writer adopted and final release recorded in the Completed installation transaction |
| `discarded` | required `source_cut_id` string or null, `reason` | Actual whole original physical/backend/Core joins under exact historical cleanup custody |

`public_readiness` contains only its original nonce and
`decoder_startup: fresh-receiver-first-decoded-frame`. Intent, private and public
nonces are distinct. Generations are independent namespaces, not arithmetic
aliases. Wire cut IDs are nonempty bounded visible ASCII strings; the original
realm/u64 F never becomes a JSON number. Phase replay preserves every immutable
ID/binding/cut/challenge. State/shape alone cannot supply the required owners.

During ordinary replacement, Core continues delivering media to OLD while B warms. Once the
target reports decoded readiness and a successful private paint on B, Core drains OLD and records its last exposed
original-frame ordinal. The warmed writer must submit an entire keyframe beyond
that ordinal. After actual Core publication, the original target WSS peer can
receive a signed, uncorrelated `connection.ready` with one public receive-only B
descriptor and `receiver_video_release`. Its envelope names the original scoped
operation and the target Connection. The release binds the final old ordinal,
new keyframe ordinal, physical writer incarnation, primary SSRC and first public
RTP timestamp. The installed selected route remains current through delivery.
The physical peer reserves delivery capacity before it accepts public readiness.
It can send the same immutable release in up to six freshly signed envelopes at
0, 100, 300, 700, 1500 and 3100 ms from publication. A delayed writer skips
missed retry times. A verified `handoff.received` for this publication stops the
remaining repeats. Delivery ends within five seconds or earlier if the
original operation, selected route, credential or physical peer loses authority.
The peer holds at most 16 pending reservations and publications. Each retry
describes the original switch and uses its original receiver, stream and floor.
The warmed renderer applies the floor once on its original track. The v1 release
profile itself has no receiver-to-server receipt; that is the negotiated
[publication receipt](connect-uctp.md#signed-receiver-acknowledgment-for-a-webrtc-publication).
This repeat is the written [OPS-010 exception](connect-operations.md#operation-notices). The original
`completed` / `activated` response records the same release and settles the
operation separately. Both ordinary and opt-in bridge handoffs use this final
release. Only opt-in bridge warmup exposes
`receiver_video_pre_cut_keyframes` and the provisional `receiver_video_post_cut`.

Before negotiated B binding, terminal cleanup emits no wire Phase or invented
MID/SSRC. A known physical move that stopped may settle as stopped without
Activated; it is nonrenderable. Completed replay never repairs a missing
Activated with a later append. Discarded records cleanup only and cannot thaw
OLD; actual same Closed token and fresh OLD/every selected publisher authority
are separate requirements. A typed owned NotSubmitted capture may support
cleanup only after its exact durable pre-Core negative is verified; raw failed
or actual CommitUnknown rows cannot substitute.

The public acknowledgment is a closed `replacement_preparation` marker in the
SAME original signed `connection.offer`: `profile:
connect-replacement-public-video-ready-v1`, `operation_record_id`,
`public_video_readiness`. The latter has original `reservation_id`,
`source_cut_id`, public `nonce`, exact `binding`, positive `decoded_frames`,
positive `painted_frames`, required `decoded_keyframes` positive or null, and the startup literal above.
A present key count must not exceed frames; absent native key counters require
explicit null. Audio/private A evidence is separate. Every other frozen offer,
signer/key/device/credential/scope field remains identical. Host compares the
whole original captured marker, including counts, before replay; a Store result
observation does not reconstruct capture or grant media or renew expiry.

### Paint before switching video

Before stopping OLD, require a signed observation of at least one successful
full-frame draw from the exact replacement B receiver on its private staging
surface. Require `1 <= painted_frames <= decoded_frames` in the safe integer
range. The original reservation, target generation, cut, nonce, binding,
writer and current authorization still apply. Pre-cut bridge output, the
private preview A, decoder statistics or receipt of an RTP packet cannot
supply this proof. A failed paint, stale track or expired grant cannot
authorize the switch. The same original budget covers the entire preparation.

The browser draws in a video frame callback on the original element and
checks for pixels on a fresh detached canvas. A black frame is valid.
Discard the pixels immediately. The signed marker carries only a count.
A target attests to its local draw. The server cannot see a physical display.

The private draw never qualifies as public delivery. After publication
the SDK verifies the signed release and its final RTP floor, then paints
the first eligible picture on the application canvas before signaling
`onReplacementVideo`. A failed public draw cannot signal selection. The
receiver receipt and independent public media measurements retain their
own requirements. A post-publication failure cannot restore OLD by itself.

HTTP exposes current-authorized original status/cancel/recovery only. HTTP
`connection.offer` is 501 unsupported, and no HTTP payload acquires physical
readiness/custody. See [the schema source](schemas/webrtc-public-video-1.schema.json)
and `WebRtcPublicVideo*` components in the canonical HTTP reference. The schema
checks closed structure and safe scalar bounds. Runtime additionally enforces
original cross-field equality, distinct IDs/nonces, key-count relation, actual
native receiver/writer ownership, current authority and publication/close proofs.
