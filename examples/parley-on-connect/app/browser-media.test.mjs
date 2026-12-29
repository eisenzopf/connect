import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import vm from "node:vm";
import { MediaTimeline, CaptureClock, senderReport, rtpTimestamp, PlayoutDelay, PlayoutLine, playoutTime } from "./ui/media-clock.mjs";
const report = (ssrc, rtp, ntp) => ({ ssrc, rtp, ntp: ntp.toString(), packets: 1, octets: 3, cname: "synthetic" });
test("capture reports pair distinct original device clocks with the same current wall clock without refreshing old frames", () => {
    let now = 1000000;
    const audio = new CaptureClock(() => now, 0), video = new CaptureClock(() => now, 0);
    const stats = { ssrc: 7, packets: 1, octets: 3 };
    assert.equal(audio.sample(48000, stats, "synthetic"), null);
    audio.observe(9000000); video.observe(15000000); now = 1300000;
    const a = audio.sample(48000, stats, "synthetic"), v = video.sample(90000, { ...stats, ssrc: 8 }, "synthetic");
    assert.equal(a.ntp, v.ntp);
    assert.equal(a.rtp, rtpTimestamp(9300000, 48000)); assert.equal(v.rtp, rtpTimestamp(15300000, 90000));
    const receive = new MediaTimeline(() => now);
    receive.register("audio", 48000); receive.register("video", 90000);
    receive.report("audio", a); receive.report("video", v);
    assert.equal(receive.timestamp("audio", 7, a.rtp).timestampUs, receive.timestamp("video", 8, v.rtp).timestampUs);
    const old = receive.timestamp("audio", 7, rtpTimestamp(9000000, 48000));
    assert.ok(Math.abs(old.timestampUs - 1000000) <= 1);
    assert.ok(playoutTime(old.timestampUs, now, 0.5) < 0.5);
    audio.observe(99000000); // Later observations cannot replace the original clock.
    assert.equal(audio.sample(48000, stats, "synthetic").rtp, a.rtp);
});
test("playout uses the mapped local clock after SR correction and never makes a delayed frame fresh", () => {
    // An old first decoded packet cannot pin the presentation origin. Later SR
    // mapped AV frames must use their real local monotonic targets directly.
    assert.ok(playoutTime(1000000, 2020000, 0.5) < 0.5);
    assert.ok(Math.abs(playoutTime(2000000, 2020000, 0.5) - 0.56) < 1e-10);
    assert.ok(Math.abs(playoutTime(2010000, 2020000, 0.5) - 0.57) < 1e-10);
    assert.ok(playoutTime(2300000, 2020000, 0.5) > 0.7);
    // A suspended or differently advancing audio clock introduces no retained
    // offset; the same local target still has60ms remaining at current audioNow.
    assert.ok(Math.abs(playoutTime(5000000, 5020000, 1.1) - 1.16) < 1e-10);
    assert.throws(() => playoutTime(1, 2, NaN), { code: "app-media-clock" });
});
test("capture clock uses exact NTP integers and wraps RTP without truncating the source timeline", () => {
    const value = senderReport(1000000, 48000, { ssrc: 7, packets: 1, octets: 3 }, "synthetic", 0);
    assert.equal(value.ntp, (2208988801n << 32n).toString());
    assert.equal(value.rtp, 48000);
    assert.equal(rtpTimestamp(90000000000, 48000), 25032704);
    assert.throws(() => rtpTimestamp(NaN, 48000), { code: "app-media-clock" });
    assert.throws(() => senderReport(1, 44100, { ssrc: 7, packets: 1, octets: 3 }, "synthetic", 0), { code: "app-media-clock" });
});
test("audio and video use one NTP playout origin across independent RTP clock rates", () => {
    let now = 1000000; const clock = new MediaTimeline(() => now), ntp = 10n << 32n;
    clock.register("audio", 48000); clock.register("video", 90000);
    assert.ok(clock.report("audio", report(7, 0, ntp)));
    now = 1050000;
    assert.ok(clock.report("video", report(8, 4500, ntp + (1n << 32n) / 20n)));
    now = 1100000;
    const audio = clock.timestamp("audio", 7, 4800), video = clock.timestamp("video", 8, 9000);
    assert.equal(audio.synchronized, true); assert.equal(video.synchronized, true);
    assert.ok(Math.abs(audio.timestampUs - video.timestampUs) <= 1);
    assert.equal(audio.timestampUs, 1099999);
    assert.equal(clock.report("audio", report(7, 0, ntp)), false);
});
test("a corrected SR cannot map its generation into the future or make delayed media fresh", () => {
    let now = 1000000; const clock = new MediaTimeline(() => now), ntp = 10n << 32n;
    clock.register("audio", 48000); clock.register("video", 90000);
    clock.report("audio", report(7, 0, ntp)); clock.timestamp("audio", 7, 0);
    now = 1100000;
    const corrected = ntp + (3n << 32n) / 10n;
    assert.ok(clock.report("audio", report(7, 4800, corrected)));
    const audio = clock.timestamp("audio", 7, 4800);
    assert.equal(audio.clockChanged, true); assert.equal(audio.timestampUs, now);
    clock.report("video", report(8, 27000, corrected));
    const video = clock.timestamp("video", 8, 27000);
    assert.equal(video.timestampUs, audio.timestampUs);
    assert.ok(Math.abs(clock.timestamp("audio", 7, 0).timestampUs - 1000000) <= 1);
    // A later report with a larger receive delay cannot move the shared
    // offset forward and replay queued old content as newly captured media.
    now = 3000000;
    clock.report("audio", report(7, 9600, corrected + (1n << 32n) / 10n));
    const delayed = clock.timestamp("audio", 7, 9600);
    assert.equal(delayed.clockChanged, false);
    assert.ok(Math.abs(delayed.timestampUs - 1200000) <= 1);
    assert.ok(playoutTime(delayed.timestampUs, now, 2) < 2);
});
test("RTP wrap is continuous; an expired report or source change supplies no old synchronization", () => {
    let now = 1000000; const clock = new MediaTimeline(() => now);
    clock.register("audio", 48000); clock.report("audio", report(7, 0xffffff00, 10n << 32n));
    clock.timestamp("audio", 7, 0xffffff00); now += 20000;
    assert.ok(Math.abs(clock.timestamp("audio", 7, 704).timestampUs - now) <= 1);
    now += 4000000;
    assert.equal(clock.timestamp("audio", 7, 1664).synchronized, false);
    const changed = clock.timestamp("audio", 8, 0);
    assert.equal(changed.changed, true); assert.equal(changed.synchronized, false);
    assert.equal(changed.timestampUs, now);
});
test("unreported RTP retains its original gaps and never acquires an invented synchronized clock", () => {
    let now = 1000000; const clock = new MediaTimeline(() => now);
    clock.register("audio", 48000);
    assert.equal(clock.timestamp("audio", 7, 0).timestampUs, 1000000);
    now += 100000;
    const next = clock.timestamp("audio", 7, 4800);
    assert.equal(next.timestampUs, 1100000); assert.equal(next.synchronized, false);
    clock.clear(); assert.throws(() => clock.timestamp("audio", 7, 4800), { code: "app-media-clock" });
});
test("the actual capture worklet holds one message credit, preserves source sample time, and stops", async () => {
    const messages = []; let Processor;
    const context = { currentFrame: 0, registerProcessor: (_name, value) => { Processor = value; },
        AudioWorkletProcessor: class { constructor() { this.port = { postMessage: value => messages.push(value) }; } } };
    vm.runInNewContext(await readFile(new URL("./ui/audio-worklet.mjs", import.meta.url), "utf8"), context);
    const capture = new Processor(), input = new Float32Array(128).fill(0.25);
    const quantum = () => { const value = capture.process([[input]], [[new Float32Array(128)]]); context.currentFrame += 128; return value; };
    for (let i = 0; i < 30; i++) quantum();
    assert.equal(messages.length, 1); assert.equal(messages[0].firstFrame, 0);
    assert.equal(messages[0].samples.length, 960);
    assert.ok(messages[0].samples.every(n => n === 0.25));
    capture.port.onmessage({ data: "credit" });
    for (let i = 0; i < 8; i++) quantum();
    assert.equal(messages.length, 2); assert.equal(messages[1].firstFrame, 3840);
    capture.port.onmessage({ data: "stop" }); assert.equal(quantum(), false); assert.equal(messages.length, 2);
});
test("without sender reports a late first packet does not push later sound into the future", () => {
    let now = 1000000;
    const timeline = new MediaTimeline(() => now); timeline.register("audio", 48000);
    // The first packet waited 200 ms while the call was set up.
    assert.deepEqual(timeline.timestamp("audio", 7, 0), { timestampUs: 1000000, synchronized: false, changed: false, clockChanged: false });
    now = 1010000;
    assert.deepEqual(timeline.timestamp("audio", 7, 9600), { timestampUs: 1010000, synchronized: false, changed: false, clockChanged: true });
    // From here every packet keeps its place, also when it is late itself.
    now = 1035000;
    assert.deepEqual(timeline.timestamp("audio", 7, 10560), { timestampUs: 1030000, synchronized: false, changed: false, clockChanged: false });
});
test("sound that always arrives too late is played later, one late frame or one good source changes nothing", () => {
    const delay = new PlayoutDelay(), phone = {}, browser = {}, near = wanted => assert.ok(Math.abs(delay.seconds - wanted) < 1e-9, `${delay.seconds} instead of ${wanted}`);
    for (let frame = 0; frame < 20; frame++) delay.observe(phone, frame % 5 === 4 ? 0.01 : -0.03);
    near(0);
    for (let frame = 0; frame < 5; frame++) { near(0); delay.observe(browser, 0.06); delay.observe(phone, -0.01 - frame / 1000); }
    near(0.034);
    for (let frame = 0; frame < 5; frame++) delay.observe(phone, -0.5);
    near(0.08); delay.clear(); near(0);
});
test("frames that belong together are played without a break; a gap or a shifted clock starts again", () => {
    const line = new PlayoutLine(), near = (value, wanted) => assert.ok(Math.abs(value - wanted) < 1e-9, `${value} instead of ${wanted}`);
    near(line.at(1000000, 20000, 0.5), 0.5);
    // The audio clock was read early, then late.
    near(line.at(1020000, 20000, 0.5134), 0.52); near(line.at(1040001, 20000, 0.5492), 0.54);
    // Two frames are missing: their time stays silent.
    near(line.at(1100000, 20000, 0.6005), 0.6005);
    // The next one follows, but the clock moved by more than a frame.
    near(line.at(1120000, 20000, 0.65), 0.65); near(line.at(1140000, 20000, 0.668), 0.67);
    line.clear(); near(line.at(1160000, 20000, 0.7001), 0.7001);
});
