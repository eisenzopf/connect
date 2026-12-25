# Python native packet interface

G6-064 implementation is complete in its recorded local scope. The Python packet
interface implements negotiated
native RTP, source-clock reports and local queue gaps through the same Client's
separate binary helper channel. It does not supply desktop capture/render or a
decoded frame API. The [reliable typed-data API](python-data.md) is implemented;
the [app-owned PCMU/VP8 utility](../../examples/sdk-media/README.md) supplies the
documented encoding/decoding path.

The helper must advertise both native Rust media support and
`managed-media-ipc-v2`. Python exposes `native-programmatic-media` only for that
combination. Unsupported helpers refuse before media attachment; there is no
HTTP or historical PCMU fallback. Deploy the compatible helper on PATH as
described in [the control guide](python-sdk.md).

Negotiate on the original Client before using media. An ID, journal snapshot or
saved operation restored on a fresh Client does not acquire another physical
peer's media bindings:

```python
import struct
from connect_sdk import (
    Client, ConversationId, SessionId, ConnectionId, StreamId, NonEmpty,
    OfferedStream, OperationId, MutationOptions, RequestOptions, RtpPacket,
)

options = RequestOptions(4000)
async with Client("client.toml") as client:
    session = client.conversations.by_id(ConversationId("room")).sessions.by_id(SessionId("session"))
    offered = await session.connections.offer(
        ConnectionId("original-connection"),
        NonEmpty(OfferedStream(StreamId("audio"), "audio", "sendrecv", NonEmpty("g.711-mu"))),
        MutationOptions(OperationId("original-offer"), options),
    )
    connection = (await offered.wait(options)).value
    negotiation = await connection.media.refresh(options)
    audio = connection.streams.by_id(StreamId("audio")).media
    # Complete RTP packet: the application owns sequence/timestamps and encoding.
    raw = struct.pack("!BBHII", 0x80, 0, 1, 160, 0x12345678) + bytes([127]) * 160
    accepted = await audio.send_rtp(RtpPacket(1, raw), options)
    assert accepted.boundary == "local-media-queue"
```

Queue admission is not delivery, decoded audio or playback. `RtpPacket` captures
immutable complete RTP bytes and validates version/header, CSRC, extensions,
padding and the 16 KiB + 12-byte RTP limit. Its `header` and `payload` are views
of those exact captured bytes; debug output omits media contents.

Stamp audio by counting samples, not from the clock: every 20 ms frame of PCMU
adds 160 to the RTP timestamp, however early or late it is sent. A stamp taken
from the send time makes continuous audio look cut, and the server's mixer then
drops waiting frames. Send silence frames during short pauses. If you stop
sending instead, add the whole frames you did not send to the next timestamp.

`await audio.receive_packet(options)` returns one of:

- `RtpPacket`: the complete negotiated RTP packet, with its transport sequence.
- `ClockPacket`: a `SenderClockReport`, separate from RTP or readiness. NTP stays
  an exact Python integer and is transported as a canonical decimal string.
- `MediaGap`: the number of packets dropped by the local bounded queue, separate
  from network loss observable through transport/RTP sequence numbers.

With a newly built helper, the shared Rust receive inbox expires live RTP and
source-clock packets after 200 ms of local queue residence. Expired packets
produce a `MediaGap` before any remaining current packets; capacity and age loss
both count toward `overflow_drops`. Reliable data uses a separate inbox and does
not expire under this policy. Local queue age does not prove end-to-end latency.
The previously sealed 3732254 candidate predates this correction.

The Python adapter also expires an RTP/clock result that completed after a local
wait was cancelled and then remained in its retained slot for 200 ms. The next
wait returns `MediaGap(1)` without replaying the original read or restarting its
helper. Existing gap counts and reliable-data results remain exact and
recoverable. Rust inbox statistics exclude these adapter-only discards, which
appear in the returned gap. This behavior needs the updated Python package;
the sealed 3732254 Python package predates it.

`send_clock(sequence, report, options)` requires negotiated source-clock support.
Reports must describe the application's actual source; a report does not prove
that another participant received or rendered media. `client.media.stats()`
returns exact counters and current bounded native queue sizes.

The channel permits at most 16 pending exchanges and uses bounded socket write
buffers. Read handles for the same Stream share one pending receive. Cancelling
a read wait leaves its original packet/future owned for the next wait; concurrent
reads on that Stream refuse with conflict. Cancelling an unsent packet refuses
before submission; cancelling a sent wait reports uncertainty without replay or
restarting the control helper. Clocks and local queue gaps never become fake RTP.

Use `async with Client(...)` or `await client.close(options)` to own all original
helper/socket tasks. `client.media.close()` retires and joins its local binary
channel while retaining control; it does not silently submit Connection/Session
mutations. Use their ordinary end operations with stable IDs for those changes.
Incomplete bounded cleanup remains an explicit error and retains its owned work
for a later close; a partial binary write is never restarted on a reused channel.

The [scoped evidence](../evidence/gate-6/python-media-packets.json) records 206
component checks, 40 negative type constraints, and an installed Python 3.14.7
wheel using default PATH lookup against real local EdDSA/ES256 listeners. The
installed journey proves negotiation and RTP/clock local queue admission,
original control/restart/current authorization and original process/server joins.
It does not qualify decoded language media, reliable typed data, Node media,
Linux/remote profiles or the full platform/package/parity matrix.

The packet and [typed-data facade](python-data.md) require
`connect-sdk-media/2` (`C6M2`). RTP's complete-packet maximum remains 16396 bytes;
reliable data supports the full 64 KiB contract when the host permits it.
The installed-wheel evidence above records the earlier v1 packet source. Current
v2 source verification, 217 component functions/43 negative type constraints and
the installed native5 typed-data journey are recorded in
[Python reliable-data evidence](../evidence/gate-6/python-reliable-data.json).

The [decoded-language evidence](../evidence/gate-6/language-decoded-media.json)
records the current native6 journey with the rebuilt original helper: identified
PCMU audio and six independently decoded VP8 frames in both directions under
EdDSA/ES256, alongside full-size typed data, current authority and original joins.
The complete installed platform/facade matrix and acceptance remain open.


Selected native video supports `await stream.request_keyframe(options)` and
`await stream.receive_video_feedback(options)`. Consume each returned reference
once with `await stream.consume_video_feedback(hint, options)`. A missing permit
means it is no longer usable; check `permit.is_fresh()` immediately before
forcing the next fresh encoder frame. The permit charges the full consumption
RPC round trip against the original Rust deadline. Response arrival cannot
renew it, and an equal-looking copied reference is not the captured object.
`RtpPacket.video_epoch` exposes matched receive history while preserving original
packet bytes. Set `native_video_feedback = true` in the original helper SDK
TOML, before `[control]`, to opt in; it defaults to false. Server selection must
confirm the profile. Integrated transport qualification is tracked separately
in the Gate 6 evidence.
