// Application playout timing over the public SDK's typed RTP/SR observations.
const fail = () => { throw Object.assign(Error("Invalid media clock"), { code: "app-media-clock" }); };
const uint = n => Number.isInteger(n) && n >= 0 && n <= 0xffffffff;
// MediaTimeline already maps RTP/NTP into this page's monotonic clock.
// Convert that clock into current WebAudio time; the first decoded frame must
// not introduce a second origin that survives an initial SR correction.
export function playoutTime(timestampUs, nowUs, audioNow) {
    if (!Number.isSafeInteger(timestampUs) || !Number.isSafeInteger(nowUs) ||
        !Number.isFinite(audioNow) || audioNow < 0) fail();
    return audioNow + (timestampUs - nowUs) / 1000000 + 0.08;
}
/** Sound that belongs together is played without a break. The audio clock moves
 * in steps, so a time read for each frame would shift them against each other.
 * A real gap, or a shift of a whole frame, starts at the measured time again. */
export class PlayoutLine {
    #next;
    at(timestampUs, durationUs, desired) {
        const next = this.#next, joined = next && Math.abs(timestampUs - next.timestampUs) <= 1000 && Math.abs(desired - next.time) < durationUs / 1000000;
        const time = joined ? next.time : desired;
        this.#next = { timestampUs: timestampUs + durationUs, time: time + durationUs / 1000000 };
        return time;
    }
    clear() { this.#next = undefined; }
}
/** Sound that comes a longer way, such as from a telephone, can arrive later
 * than the usual delay allows, every frame of it. Then everything in this page
 * is played that much later; one late frame alone changes nothing. The delay
 * only grows, up to a limit, and sound and picture share it. */
export class PlayoutDelay {
    #extra = 0; #sources = new Map();
    get seconds() { return this.#extra; }
    /** Seconds until this source's frame is due; negative when it is too late. */
    observe(source, due) {
        if (due >= -1 / 48000) { this.#sources.delete(source); return; }
        const late = this.#sources.get(source) ?? { frames: 0, most: 0 };
        late.frames++; late.most = Math.max(late.most, -due); this.#sources.set(source, late);
        if (late.frames < 5) return;
        this.#extra = Math.min(0.08, this.#extra + late.most + 0.02); this.#sources.clear();
    }
    clear() { this.#extra = 0; this.#sources.clear(); }
}
export function rtpTimestamp(timestampUs, rate) {
    if (!Number.isSafeInteger(timestampUs) || timestampUs < 0 || ![48000, 90000].includes(rate)) fail();
    return Number(BigInt.asUintN(32, (BigInt(timestampUs) * BigInt(rate) + 500000n) / 1000000n));
}
export function senderReport(timestampUs, rate, stats, cname, unixOriginUs = Math.round(performance.timeOrigin * 1000)) {
    const rtp = rtpTimestamp(timestampUs, rate);
    if (!Number.isSafeInteger(unixOriginUs) || unixOriginUs < 0 ||
        ![stats.ssrc, stats.packets, stats.octets].every(uint) || typeof cname !== "string" || !cname || cname.length > 128) fail();
    const unix = BigInt(unixOriginUs) + BigInt(timestampUs);
    const ntp = BigInt.asUintN(64, ((unix / 1000000n + 2208988800n) << 32n) + ((unix % 1000000n) << 32n) / 1000000n);
    return { ...stats, rtp, ntp: ntp.toString(), cname };
}
// Device/source clocks need not start at the page's monotonic origin. Keep RTP
// in the original source clock and pair its extrapolated current point with
// current wall time, rather than treating a source timestamp as wall time.
export class CaptureClock {
    #origin; #now; #unix;
    constructor(nowUs = () => Math.round(performance.now() * 1000), unixOriginUs = Math.round(performance.timeOrigin * 1000)) {
        this.#now = nowUs; this.#unix = unixOriginUs;
    }
    observe(timestampUs) {
        if (!Number.isSafeInteger(timestampUs) || timestampUs < 0) fail();
        this.#origin ??= { source: timestampUs, local: this.#now() };
    }
    sample(rate, stats, cname) {
        if (!this.#origin) return null;
        const now = this.#now(), source = this.#origin.source + now - this.#origin.local;
        return { ...senderReport(now, rate, stats, cname, this.#unix), rtp: rtpTimestamp(source, rate) };
    }
}
export class MediaTimeline {
    #tracks = new Map(); #base; #version = 0; #now;
    constructor(nowUs = () => Math.round(performance.now() * 1000)) { this.#now = nowUs; }
    register(id, rate) {
        if (this.#tracks.has(id) || this.#tracks.size >= 8 || ![48000, 90000].includes(rate)) fail();
        this.#tracks.set(id, { rate });
    }
    report(id, report) {
        const t = this.#tracks.get(id);
        if (!t || ![report.ssrc, report.rtp, report.packets, report.octets].every(uint) ||
            typeof report.ntp !== "string" || !/^(0|[1-9][0-9]{0,19})$/.test(report.ntp) ||
            BigInt(report.ntp) >= 2n ** 64n || typeof report.cname !== "string" || report.cname.length > 255) fail();
        const ntp = BigInt(report.ntp), now = this.#now();
        if (ntp === 0n || !report.packets) return false;
        if (t.report?.ssrc === report.ssrc && BigInt.asIntN(64, ntp - t.report.ntp) <= 0n) return false;
        t.report = { ...report, ntp, seen: now };
        // Use the minimum observed receive offset for this common NTP clock.
        // A later SR may correct an initial mixer/capture clock offset. An SR
        // cannot have been generated after its reception; if the old mapping
        // says so, lower the shared offset. This only makes older packets older
        // and preserves original NTP differences across all AV tracks.
        const lead = this.#base ? this.#base.local +
            Number(BigInt.asIntN(64, ntp - this.#base.ntp) * 1000000n / (1n << 32n)) - now : Infinity;
        if (lead > 0) {
            this.#base = { ntp, local: now };
            // Sub-frame clock refinements do not retire otherwise valid output.
            if (lead >= 20000) this.#version++;
        }
        return true;
    }
    timestamp(id, ssrc, timestamp) {
        const t = this.#tracks.get(id);
        if (!t || !uint(ssrc) || !uint(timestamp)) fail();
        const now = this.#now(), changed = t.ssrc !== undefined && t.ssrc !== ssrc;
        const clockChanged = t.clockVersion !== undefined && t.clockVersion !== this.#version;
        t.clockVersion = this.#version;
        if (t.ssrc !== ssrc) {
            t.ssrc = ssrc; t.first = t.newest = timestamp; t.local = now;
            if (t.report?.ssrc !== ssrc) t.report = undefined;
        }
        const extended = t.newest + ((timestamp - (t.newest >>> 0)) | 0);
        t.newest = Math.max(t.newest, extended);
        const fallback = t.local + Math.round((extended - t.first) * 1000000 / t.rate);
        if (t.report?.ssrc === ssrc && now - t.report.seen <= 3000000) {
            const sample = BigInt.asUintN(64, t.report.ntp + (BigInt((timestamp - t.report.rtp) | 0) << 32n) / BigInt(t.rate));
            const mapped = this.#base.local + Number(BigInt.asIntN(64, sample - this.#base.ntp) * 1000000n / (1n << 32n));
            if (Number.isSafeInteger(mapped) && Math.abs(mapped - now) <= 10000000)
                return { timestampUs: mapped, synchronized: true, changed, clockChanged };
        }
        // Without a sender report the first packet sets the clock, and that one
        // may have waited while the call was set up. No packet arrives before it
        // was sent, so one that seems early proves how late the first one was.
        const lead = fallback - now;
        if (lead <= 0) return { timestampUs: fallback, synchronized: false, changed, clockChanged };
        t.local -= lead;
        return { timestampUs: now, synchronized: false, changed, clockChanged: clockChanged || lead >= 20000 };
    }
    clear() { this.#tracks.clear(); this.#base = undefined; this.#version = 0; }
}
