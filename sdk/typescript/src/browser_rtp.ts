import {
    clonePublicationPacket,
    settlePublicationPacket,
} from "./browser_video_publication.js";
import { ConnectError } from "./errors.js";
import { identifier } from "./uctp_wire.js";

export const MEDIA_LIMITS = Object.freeze({
    rtpBytes: 1180,
    frameBytes: 256 * 1024,
    assemblyMs: 200,
    frames: 8,
    fragments: 64,
    audioPackets: 10,
    videoPackets: 64,
    sendBytes: 76032,
});
export interface RtpDatagram {
    flags: number;
    handle: number;
    datagramSequence: number;
    payloadType: number;
    marker: boolean;
    sequence: number;
    timestamp: number;
    ssrc: number;
    csrc: number[];
    extensionProfile?: number;
    padding: number;
    payload: Uint8Array;
}
const invalid = (): never => {
    throw new ConnectError("protocol", "Invalid UCTP/RTP media packet");
};

/** Complete RTP v2 parsing, including bounded RFC 8285 extension elements. */
export function decodeRtpDatagram(packet: Uint8Array): RtpDatagram {
    if (packet.length < 20 || packet.length > MEDIA_LIMITS.rtpBytes + 8)
        return invalid();
    const view = new DataView(
        packet.buffer,
        packet.byteOffset,
        packet.byteLength,
    );
    const handle = view.getUint16(2);
    if (packet[0] !== 1 || !handle || packet[8] >>> 6 !== 2) return invalid();
    let offset = 20 + (packet[8] & 15) * 4;
    if (offset > packet.length) return invalid();
    const csrc: number[] = [];
    for (let i = 20; i < offset; i += 4) csrc.push(view.getUint32(i));
    let extensionProfile: number | undefined;
    if (packet[8] & 16) {
        if (offset + 4 > packet.length) return invalid();
        extensionProfile = view.getUint16(offset);
        const length = view.getUint16(offset + 2) * 4;
        offset += 4;
        const end = offset + length;
        if (end > packet.length) return invalid();
        if (extensionProfile === 0xbede) {
            for (let i = offset; i < end;) {
                const head = packet[i++],
                    id = head >>> 4;
                if (id === 15 || (id === 0 && (head & 15) !== 0)) break;
                if (id === 0) continue;
                i += (head & 15) + 1;
                if (i > end) return invalid();
            }
        } else if ((extensionProfile & 0xfff0) === 0x1000) {
            for (let i = offset; i < end;) {
                if (!packet[i++]) continue;
                if (i >= end) return invalid();
                i += 1 + packet[i];
                if (i > end) return invalid();
            }
        }
        offset = end;
    }
    let end = packet.length,
        padding = 0;
    if (packet[8] & 32) {
        padding = packet[end - 1];
        if (!padding || padding > end - offset) return invalid();
        end -= padding;
    }
    return {
        flags: packet[1],
        handle,
        datagramSequence: view.getUint32(4),
        payloadType: packet[9] & 127,
        marker: !!(packet[9] & 128),
        sequence: view.getUint16(10),
        timestamp: view.getUint32(12),
        ssrc: view.getUint32(16),
        csrc,
        extensionProfile,
        padding,
        payload: packet.subarray(offset, end),
    };
}

export interface MediaBinding {
    handle: number;
    streamId: string;
    connectionId: string;
    sessionId: string;
    generation: number;
    kind: "audio" | "video" | "screen";
    codec: "opus" | "vp8";
    payloadType: number;
    direction: "sendrecv" | "sendonly" | "recvonly";
}
/** Local routing remembers retired physical handles. Server authorization is authoritative. */
export class MediaBindings {
    private readonly used = new Set<number>();
    private readonly active = new Map<number, Readonly<MediaBinding>>();
    register(binding: MediaBinding): void {
        if (
            !Number.isInteger(binding.handle) ||
            binding.handle < 1 ||
            binding.handle > 65535 ||
            !identifier(binding.streamId) ||
            !identifier(binding.connectionId) ||
            !identifier(binding.sessionId) ||
            !Number.isSafeInteger(binding.generation) ||
            binding.generation < 1 ||
            !Number.isInteger(binding.payloadType) ||
            binding.payloadType < 0 ||
            binding.payloadType > 127 ||
            !["sendrecv", "sendonly", "recvonly"].includes(binding.direction) ||
            !(
                (binding.kind === "audio" && binding.codec === "opus") ||
                (["video", "screen"].includes(binding.kind) &&
                    binding.codec === "vp8")
            )
        )
            throw new ConnectError(
                "unsupported-media-profile",
                "Use a negotiated Opus/VP8 binding",
            );
        if (this.used.has(binding.handle) || this.active.size >= 256)
            throw new ConnectError(
                "protocol",
                "Physical media handle reused or binding limit exceeded",
            );
        this.used.add(binding.handle);
        this.active.set(binding.handle, Object.freeze({ ...binding }));
    }
    retire(handle: number): void {
        this.active.delete(handle);
    }
    retireConnection(id: string): void {
        for (const [handle, binding] of this.active)
            if (binding.connectionId === id) this.active.delete(handle);
    }
    require(
        handle: number,
        direction: "send" | "receive",
        payloadType?: number,
    ): Readonly<MediaBinding> {
        const binding = this.active.get(handle);
        if (
            !binding ||
            (direction === "send"
                ? binding.direction === "recvonly"
                : binding.direction === "sendonly") ||
            (payloadType !== undefined && payloadType !== binding.payloadType)
        )
            throw new ConnectError(
                "protocol",
                "Unknown, retired or incompatible media binding",
            );
        return binding;
    }
    clear(): void {
        this.active.clear();
    }
}

/** Each sender has its own RTP SSRC/sequence and physical datagram sequence. */
export class RtpSender {
    private sequence: number;
    private datagramSequence = 0;
    private readonly ssrc: number;
    private packets = 0;
    private octets = 0;
    constructor(
        private readonly binding: Readonly<MediaBinding>,
        private readonly maxDatagramBytes = MEDIA_LIMITS.rtpBytes + 8,
    ) {
        const checked = new MediaBindings();
        checked.register(binding);
        checked.require(binding.handle, "send");
        this.binding = Object.freeze({ ...binding });
        const random = crypto.getRandomValues(new Uint32Array(2));
        this.sequence = random[0] & 65535;
        this.ssrc = random[1];
        if (
            !Number.isInteger(maxDatagramBytes) ||
            maxDatagramBytes < 64 ||
            maxDatagramBytes > MEDIA_LIMITS.rtpBytes + 8
        )
            throw new ConnectError(
                "unsupported-media-profile",
                "Invalid negotiated datagram MTU",
            );
    }
    /** Record only a successful local RTP writer submission, never packetization. */
    submitted(bytes: Uint8Array): {
        ssrc: number;
        packets: number;
        octets: number;
    } {
        const packet = decodeRtpDatagram(bytes);
        if (
            packet.handle !== this.binding.handle ||
            packet.ssrc !== this.ssrc ||
            packet.payloadType !== this.binding.payloadType
        )
            return invalid();
        this.packets = (this.packets + 1) >>> 0;
        this.octets = (this.octets + packet.payload.length) >>> 0;
        return { ssrc: this.ssrc, packets: this.packets, octets: this.octets };
    }
    nextDatagramSequence(): number {
        return this.datagramSequence++ >>> 0;
    }
    packetize(encoded: Uint8Array, timestamp: number): Uint8Array[] {
        if (
            !encoded.length ||
            encoded.length > MEDIA_LIMITS.frameBytes ||
            !Number.isInteger(timestamp) ||
            timestamp < 0 ||
            timestamp > 0xffffffff
        )
            return invalid();
        const video = this.binding.codec === "vp8";
        const capacity = this.maxDatagramBytes - 20 - (video ? 1 : 0);
        const count = Math.ceil(encoded.length / capacity);
        if ((!video && count !== 1) || count > MEDIA_LIMITS.fragments)
            return invalid();
        const packets: Uint8Array[] = [];
        for (let i = 0; i < count; i++) {
            const payload = encoded.subarray(i * capacity, (i + 1) * capacity);
            const packet = new Uint8Array(
                    20 + (video ? 1 : 0) + payload.length,
                ),
                v = new DataView(packet.buffer);
            packet[0] = 1;
            v.setUint16(2, this.binding.handle);
            v.setUint32(4, this.datagramSequence++ >>> 0);
            packet[8] = 0x80;
            packet[9] =
                this.binding.payloadType | (video && i === count - 1 ? 128 : 0);
            v.setUint16(10, this.sequence++ & 65535);
            v.setUint32(12, timestamp);
            v.setUint32(16, this.ssrc);
            if (video) packet[20] = i === 0 ? 0x10 : 0;
            packet.set(payload, video ? 21 : 20);
            packets.push(packet);
        }
        return packets;
    }
}

interface Assembly {
    ssrc: number;
    timestamp: number;
    created: number;
    fragments: Map<number, Uint8Array>;
    datagrams: Map<number, number>;
    bytes: number;
    start?: number;
    end?: number;
}
export interface Vp8Frame {
    /** First original fragment arrival; assembly/reordering never renews age. */
    arrived: number;
    bytes: Uint8Array;
    timestamp: number;
    ssrc: number;
    key: boolean;
    /** Complete contiguous RTP range, including both endpoints. */
    firstSequence: number;
    lastSequence: number;
    /** Original outer datagram sequence of every assembled fragment. */
    datagramSequences: readonly number[];
    sourceNtp?: string;
    sourceClock?: Readonly<{ ntp: string; rtpTimestamp: number }>;
}
interface CompletedAssembly {
    at: number;
    key?: { frame: WeakRef<Vp8Frame>; arrived: number };
}
/** Loss never produces a partial decoded frame; expired assemblies release all bytes. */
export class Vp8Assembler {
    private readonly pending = new Map<string, Assembly>();
    private readonly completed = new Map<string, CompletedAssembly>();
    private readonly recovered = new Map<number, number>();
    private fragments = 0;
    private remove(key: string): void {
        const frame = this.pending.get(key);
        if (frame) this.fragments -= frame.fragments.size;
        this.pending.delete(key);
    }
    /** Only incomplete frames need a wake. The bounded duplicate history
     * is checked and aged on the next packet, with no decoder work due. */
    get nextExpiry(): number {
        let at = Infinity;
        for (const partial of this.pending.values())
            at = Math.min(at, partial.created + MEDIA_LIMITS.assemblyMs);
        return at;
    }
    expire(now = performance.now()): number {
        let expired = 0;
        for (const [key, frame] of this.pending)
            if (now - frame.created >= MEDIA_LIMITS.assemblyMs) {
                this.remove(key);
                expired++;
            }
        for (const [key, completion] of this.completed)
            if (now - completion.at >= MEDIA_LIMITS.assemblyMs)
                this.completed.delete(key);
        return expired;
    }
    get queuedFrames(): number {
        return this.pending.size;
    }
    get queuedFragments(): number {
        return this.fragments;
    }
    clear(): void {
        this.pending.clear();
        this.completed.clear();
        this.recovered.clear();
        this.fragments = 0;
    }
    /** Acknowledge the exact complete key accepted by the decoder after frame
     * ordering. Earlier partials for its RTP source are superseded and cannot
     * later signal another loss. This preserves newer partials' original ages. */
    retireOlderPartialsAfterKeyframe(
        frame: Vp8Frame,
        now = performance.now(),
    ): void {
        const completion = this.completed.get(
            frame.ssrc + ":" + frame.timestamp,
        );
        const key = completion?.key;
        if (
            !completion ||
            !key ||
            key.frame.deref() !== frame ||
            !Number.isFinite(now) ||
            now < key.arrived ||
            now - key.arrived >= MEDIA_LIMITS.assemblyMs
        )
            return;
        completion.key = undefined;
        const previous = this.recovered.get(frame.ssrc);
        if (previous !== undefined && ((frame.timestamp - previous) | 0) <= 0)
            return;
        for (const [id, partial] of this.pending) {
            if (
                partial.ssrc === frame.ssrc &&
                ((partial.timestamp - frame.timestamp) | 0) <= 0
            )
                this.remove(id);
        }
        if (
            previous === undefined &&
            this.recovered.size >= MEDIA_LIMITS.frames
        )
            this.recovered.delete(this.recovered.keys().next().value!);
        this.recovered.set(frame.ssrc, frame.timestamp);
    }
    push(
        packet: RtpDatagram,
        now = performance.now(),
        capacity: { frames: number; fragments: number } = {
            frames: MEDIA_LIMITS.frames,
            fragments: MEDIA_LIMITS.fragments,
        },
    ): Vp8Frame | undefined {
        this.expire(now);
        if (capacity.frames < 1 || capacity.fragments < 1) return undefined;
        const frames = Math.min(MEDIA_LIMITS.frames, capacity.frames);
        const fragments = Math.min(MEDIA_LIMITS.fragments, capacity.fragments);
        const p = packet.payload;
        if (p.length < 2) return invalid();
        let offset = 1;
        // RFC 7741 X/I/L/T/K fields are bounded before reading codec bytes.
        if (p[0] & 128) {
            if (offset >= p.length) return invalid();
            const extension = p[offset++];
            if (extension & 128) {
                if (offset >= p.length) return invalid();
                const picture = p[offset++];
                if (picture & 128) offset++;
            }
            if (extension & 64) offset++;
            if (extension & 48) offset++;
        }
        if (offset >= p.length || (p[0] & 15) !== 0) return invalid();
        const key = packet.ssrc + ":" + packet.timestamp;
        const recovered = this.recovered.get(packet.ssrc);
        if (
            this.completed.has(key) ||
            (recovered !== undefined &&
                ((packet.timestamp - recovered) | 0) <= 0)
        )
            return undefined;
        let frame = this.pending.get(key);
        if (!frame) {
            while (this.pending.size >= frames || this.fragments >= fragments)
                this.remove(this.pending.keys().next().value!);
            frame = {
                ssrc: packet.ssrc,
                timestamp: packet.timestamp,
                created: now,
                fragments: new Map(),
                datagrams: new Map(),
                bytes: 0,
            };
            this.pending.set(key, frame);
        }
        if (frame.fragments.has(packet.sequence)) return undefined;
        if (
            this.fragments >= fragments ||
            frame.bytes + p.length - offset > MEDIA_LIMITS.frameBytes
        ) {
            this.remove(key);
            return undefined;
        }
        frame.fragments.set(packet.sequence, p.slice(offset));
        frame.datagrams.set(packet.sequence, packet.datagramSequence);
        this.fragments++;
        frame.bytes += p.length - offset;
        if (p[0] & 16) {
            if (frame.start !== undefined && frame.start !== packet.sequence) {
                this.remove(key);
                return undefined;
            }
            frame.start = packet.sequence;
        }
        if (packet.marker) {
            if (frame.end !== undefined && frame.end !== packet.sequence) {
                this.remove(key);
                return undefined;
            }
            frame.end = packet.sequence;
        }
        if (frame.start === undefined || frame.end === undefined)
            return undefined;
        const count = ((frame.end - frame.start + 65536) & 65535) + 1;
        if (count > MEDIA_LIMITS.fragments) {
            this.remove(key);
            return undefined;
        }
        for (let i = 0; i < count; i++)
            if (!frame.fragments.has((frame.start + i) & 65535))
                return undefined;
        if (frame.fragments.size !== count) {
            this.remove(key);
            return undefined;
        }
        const output = new Uint8Array(frame.bytes);
        let at = 0;
        for (let i = 0; i < count; i++) {
            const bytes = frame.fragments.get((frame.start + i) & 65535)!;
            output.set(bytes, at);
            at += bytes.length;
        }
        this.remove(key);
        if (this.completed.size >= 64)
            this.completed.delete(this.completed.keys().next().value!);
        const complete: Vp8Frame = {
            arrived: frame.created,
            bytes: output,
            timestamp: packet.timestamp,
            ssrc: packet.ssrc,
            key: (output[0] & 1) === 0,
            firstSequence: frame.start,
            lastSequence: frame.end,
            datagramSequences: Object.freeze(
                Array.from({ length: count }, (_, i) =>
                    frame.datagrams.get((frame.start! + i) & 65535)!,
                ),
            ),
        };
        this.completed.set(key, {
            at: now,
            key: complete.key
                ? { frame: new WeakRef(complete), arrived: frame.created }
                : undefined,
        });
        return complete;
    }
}

/** Drop obsolete media instead of allowing control backpressure to accumulate speech. */
export class MediaSendQueue {
    private packets: { bytes: Uint8Array; audio: boolean; created: number }[] =
        [];
    private size = 0;
    droppedPackets = 0;
    get queuedBytes(): number {
        return this.size;
    }
    get queuedPackets(): number {
        return this.packets.length;
    }
    clear(): void {
        for (const packet of this.packets)
            settlePublicationPacket(packet.bytes, false);
        this.packets = [];
        this.size = 0;
    }
    private shift(dropped = false): Uint8Array | undefined {
        const p = this.packets.shift();
        if (p) {
            this.size -= p.bytes.length;
            if (dropped) settlePublicationPacket(p.bytes, false);
        }
        return p?.bytes;
    }
    push(
        packets: Uint8Array[],
        audio: boolean,
        now = performance.now(),
    ): boolean {
        this.expire(now);
        const bytes = packets.reduce((n, p) => n + p.length, 0);
        const limit = audio
            ? MEDIA_LIMITS.audioPackets
            : MEDIA_LIMITS.videoPackets;
        if (
            !packets.length ||
            packets.length > limit ||
            bytes > MEDIA_LIMITS.sendBytes ||
            packets.some((p) => p.length > MEDIA_LIMITS.rtpBytes + 8)
        )
            return false;
        while (
            this.size + bytes > MEDIA_LIMITS.sendBytes ||
            this.packets.filter((p) => p.audio === audio).length +
                packets.length >
                limit
        ) {
            this.shift(true);
            this.droppedPackets++;
        }
        for (const packet of packets) {
            const bytes = packet.slice();
            clonePublicationPacket(packet, bytes);
            this.packets.push({ bytes, audio, created: now });
        }
        this.size += bytes;
        return true;
    }
    private expire(now: number): void {
        while (
            this.packets[0] &&
            now - this.packets[0].created >= MEDIA_LIMITS.assemblyMs
        ) {
            this.shift(true);
            this.droppedPackets++;
        }
    }
    pop(now = performance.now()): Uint8Array | undefined {
        this.expire(now);
        return this.shift();
    }
}
