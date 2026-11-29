// Test-only WSS delivery gate. Re-dispatch the original server bytes once so
// normal SDK correlation, signature verification and replay checks still run.
export function installMediaControlHold() {
    const Original = globalThis.WebSocket;
    let armed = false;
    let requestId;
    const retained = [];
    globalThis.WebSocket = class extends Original {
        constructor(...args) {
            super(...args);
            this.addEventListener("message", event => {
                if (!requestId || typeof event.data !== "string") return;
                const frame = JSON.parse(event.data);
                if (frame.in_reply_to !== requestId) return;
                event.stopImmediatePropagation();
                if (retained.length >= 8) throw Error("Status reply exceeded fixture frame bound");
                retained.push(() => this.dispatchEvent(new MessageEvent("message", {data: event.data})));
            }, {capture: true});
        }
        send(bytes) {
            if (armed && typeof bytes === "string") {
                const frame = JSON.parse(bytes);
                if (frame.type === "operation.get") {
                    requestId = frame.id;
                    armed = false;
                }
            }
            return super.send(bytes);
        }
    };
    globalThis.mediaControlHold = {
        arm() { armed = true; },
        captured() { return retained.length > 0; },
        release() {
            if (!retained.length) throw Error("Original signed status reply never arrived");
            requestId = undefined;
            for (const dispatch of retained.splice(0)) dispatch();
        },
    };
}

export async function observeMediaDuringControlHold(page, expectedHz) {
    return page.evaluate(async frequency => {
        const f = window.videoFixture;
        const hold = window.mediaControlHold;
        const {client, options} = f.control;
        hold.arm();
        const deadline = performance.now() + 700;
        const pending = client.operationStatus(options.conversationId, options.operationId, {timeoutMs: 1000})
            .then(() => "completed", error => error.code);
        while (!hold.captured() && performance.now() < deadline)
            await new Promise(resolve => setTimeout(resolve, 10));
        if (!hold.captured()) throw Error("No server-signed status reply reached the WSS hold");
        const started = (performance.timeOrigin + performance.now()) / 1000;
        const firstVideo = f.observation.rendered;
        let video, markedAudio;
        try {
            const outcome = await pending;
            if (outcome !== "timeout") throw Error(`Held status read returned ${outcome} before release`);
            video = f.observation.rendered - firstVideo;
            markedAudio = f.observation.audioSamples.filter(row =>
                row.unix_seconds >= started && row.rms > .001 && Math.abs(row.frequency_hz - frequency) < 35).length;
            if (!video || !markedAudio) throw Error(`Media stalled during held signed read: video=${video} audio=${markedAudio}`);
        } finally {
            hold.release();
        }
        const status = await client.operationStatus(options.conversationId, options.operationId);
        if (status.state !== "completed") throw Error("Original signed operation could not be read after release");
        return {rendered_video_frames: video, identified_audio_samples: markedAudio, original_status: status.state};
    }, expectedHz);
}
