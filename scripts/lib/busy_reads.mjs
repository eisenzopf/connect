// The server may refuse a read of a Conversation for a moment while the
// Conversation is being changed, and says so: 503 authority_unavailable, or
// session_unavailable for a snapshot. The contract asks the reader to repeat it.
// A command is never repeated here, and neither is any other answer.
// Runs in Node and in the browser page.
const BUSY = new Set(["authorization/authority_unavailable", "state/session_unavailable"]);

/** Whether `failure` is such an answer to a read. */
export const busyRead = failure => failure?.certainty === "read-only" && !failure.operation && !failure.observation
    && failure.problem?.code === 503 && BUSY.has(failure.problem.category + "/" + failure.problem.reason);

/** Run `read(timeoutMs)`, repeated while busy, within the one limit of the
 * first try. Each read that was refused leaves one entry in `refused`, also if
 * it succeeded in the end: a run that needed a repeat shows it. */
export async function settledRead(name, read, {timeoutMs, refused, now = () => performance.now(),
    pause = ms => new Promise(done => setTimeout(done, ms))}) {
    const began = now(), left = () => Math.floor(began + timeoutMs - now());
    let entry;
    for (;;) {
        try {
            const value = await read(left());
            if (entry) Object.assign(entry, {settled: true, waited_ms: now() - began});
            return value;
        } catch (failure) {
            if (!busyRead(failure)) throw failure;
            if (!entry) refused.push(entry = {read: name, times: 0, settled: false, waited_ms: 0, reason: failure.problem.reason});
            entry.times++;
            entry.waited_ms = now() - began;
            await pause(Math.min(20, Math.max(0, left())));
            if (left() <= 0) throw failure;
        }
    }
}
