/** Hang up through the installed browser SDK while nobody can say what the
 * person's own network restart did. Reports numbers and states only. */

/** In the page of the person who stays: the decoded tone is still there. */
async function hearsTone({expectedHz}) {
    const f = window.videoFixture, until = performance.now() + 2000;
    const after = (performance.timeOrigin + performance.now()) / 1000;
    while (performance.now() < until) {
        const samples = f.observation.audioSamples.filter(row => row.unix_seconds >= after).slice(-3);
        if (samples.length === 3 && samples.every(row => row.rms > .001
            && Math.abs(row.frequency_hz - expectedHz) < 35)) return true;
        await new Promise(resolve => setTimeout(resolve, 25));
    }
    return false;
}

/** The same page, after the other person left: seconds until the last sound,
 * then one second of silence, and the own connection still works. */
async function staysAlone({since}) {
    const f = window.videoFixture, {client, options} = f.control;
    let ended = false;
    void f.session.ended.then(() => { ended = true; }, () => { ended = true; });
    const until = performance.now() + 4000;
    for (;;) {
        const now = (performance.timeOrigin + performance.now()) / 1000;
        const samples = f.observation.audioSamples.filter(row => row.unix_seconds >= since);
        const heard = samples.filter(row => row.rms > .001).at(-1)?.unix_seconds ?? since;
        if (now - heard >= 1 && samples.filter(row => row.unix_seconds > heard).length >= 5) {
            const offer = await client.operationStatus(options.conversationId, options.operationId, {timeoutMs: 3000});
            if (ended || offer.state !== "completed") throw Error("The other person's connection did not stay");
            return {silent_after_seconds: heard - since, silent_samples: samples.length};
        }
        if (performance.now() >= until) throw Error("The person who hung up is still heard");
        await new Promise(resolve => setTimeout(resolve, 25));
    }
}

/** The server was told not to save the result of the first restart. */
export async function hangUpAfterUnsavedRestart(pages, participants, tones) {
    const expectedHz = tones?.[1] ?? 440;
    const restart = await pages[0].evaluate(async ({selection}) => {
        const f = window.videoFixture, {client, options} = f.control;
        const selected = await client.operationStatus(options.conversationId, selection.operationId, {timeoutMs: 3000});
        const revision = selected.result?.stream_revision;
        if (!Number.isSafeInteger(revision)) throw Error("Original receive revision missing");
        const operationId = "browser-unsaved-restart";
        let refused;
        try { await f.session.restartIce(operationId, revision, 0, {timeoutMs: 4000}); }
        catch (error) { refused = error?.code ?? "unclassified"; }
        const state = (await client.operationStatus(options.conversationId, operationId, {timeoutMs: 3000})).state;
        return {told: refused, state, revision};
    }, {selection: participants[0].subscribe});
    if (restart.state !== "unknown" || !["unresolved-operation", "timeout"].includes(restart.told))
        throw Error(`The restart was told as ${restart.told} and is ${restart.state}`);
    // Without this the hang-up would prove nothing: the sound must still flow.
    if (!await pages[1].evaluate(hearsTone, {expectedHz})) throw Error("No sound was left to end");
    const end = await pages[0].evaluate(async ({operationId, revision}) => {
        const f = window.videoFixture, {client, options} = f.control;
        const since = (performance.timeOrigin + performance.now()) / 1000, began = performance.now();
        await f.session.end(operationId, revision, {timeoutMs: 5000});
        const seconds = (performance.now() - began) / 1000;
        const state = (await client.operationStatus(options.conversationId, operationId, {timeoutMs: 3000})).state;
        return {since, seconds, state};
    }, {operationId: participants[0].end.operationId, revision: restart.revision});
    if (end.state !== "completed") throw Error(`The hang-up is ${end.state}`);
    const other = await pages[1].evaluate(staysAlone, {since: end.since});
    return {status: "passed", restart_told: restart.told, restart_state: restart.state,
        end_state: end.state, end_seconds: end.seconds, ...other};
}
