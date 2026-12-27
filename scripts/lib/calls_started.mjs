// A call that is not refused or ended is not therefore running: until audio
// flows both ways for everybody in it, it stays "accepted", and the server
// refuses every device move with a plain "forbidden". Ask for the start itself,
// so that such a call is named as what it is and not as a refused move.
// Runs in Node and in the browser page, on the public SDK of either.

/** Remember, for each person, where their Conversation's events stand now.
 * `people` holds {role, conversation, sessions}: the person's own SDK
 * Conversation and the ids of the Sessions they accepted. Call it before any
 * media flows. The function it returns waits, once media flows, until every
 * person has been told of the start of each of their calls and reads it as
 * active; after `withinMs` it throws and names what is missing. */
export async function watchCallStarts(people, {timeoutMs = 5000} = {}) {
    if (!people.length || people.some(person => !person.sessions.length))
        throw Error("Somebody without a call cannot be told of its start");
    const from = await Promise.all(people.map(async person => {
        const events = person.conversation.events({}, {timeoutMs});
        try { return await events.ready(); }
        finally { await events.close(); }
    }));
    return async ({withinMs, now = () => performance.now(), pause = ms => new Promise(done => setTimeout(done, ms))}) => {
        const began = now(), left = () => Math.floor(began + withinMs - now());
        const calls = await Promise.all(people.map(async (person, index) => {
            const told = new Map(), states = new Map(person.sessions.map(id => [id, null]));
            let failure = null;
            const events = person.conversation.events({after: from[index]}, {timeoutMs: withinMs});
            try {
                while (told.size < states.size && left() > 0) {
                    const {value, done} = await within(events.next(), left());
                    if (done) break;
                    if (value.kind === "session_started" && states.has(value.sessionId))
                        told.set(value.sessionId, now() - began);
                }
            } catch (error) { failure = error; }
            finally { await events.close().catch(error => { failure ??= error; }); }
            for (const id of states.keys()) {
                const session = person.conversation.sessions.byId(id);
                try {
                    // The state is read at least once, also after the deadline,
                    // because the message names it.
                    do {
                        states.set(id, (await session.refresh({timeoutMs})).state);
                        if (states.get(id) === "active" || left() <= 0) break;
                        await pause(Math.min(100, left()));
                    } while (true);
                } catch (error) { failure ??= error; }
            }
            return person.sessions.map(id => ({role: person.role, session_id: id, state: states.get(id),
                told_after_ms: told.get(id) ?? null,
                failure: failure && {name: failure.name, kind: failure.kind ?? null}}));
        }));
        const observation = {calls: calls.flat(), waited_ms: now() - began};
        const missing = observation.calls.filter(call => call.state !== "active" || call.told_after_ms === null);
        if (missing.length) throw Object.assign(Error("Media flows, but a call has not started: " + missing.map(call =>
            `${call.session_id} is ${call.state ?? "unreadable"} for ${call.role}, who was ` +
            (call.told_after_ms === null ? "not told of a start" : "told of its start")).join("; ")),
        {name: "CallNotStartedError", code: "call-not-started", observation});
        return observation;
    };
}

/** An event may never come, and the reader's own limit counts from each read. */
async function within(read, ms) {
    let timer;
    const late = new Promise((_, refuse) => {
        timer = setTimeout(() => refuse(Object.assign(Error("No further event"), {name: "CallStartDeadline"})), ms);
    });
    read.catch(() => {});
    try { return await Promise.race([read, late]); }
    finally { clearTimeout(timer); }
}
