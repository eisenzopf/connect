import { test } from "node:test";
import assert from "node:assert/strict";
import { watchCallStarts } from "../lib/calls_started.mjs";

/** One person's SDK Conversation over a journal that the test writes. */
function person(role, sessions, { states = {}, journal = [], refusal } = {}) {
    let wake = () => {};
    const open = new Set(), reads = [];
    const conversation = {
        events({ after }) {
            const reader = {};
            open.add(reader);
            let at = after;
            return {
                async ready() { return journal.length; },
                async next() {
                    if (refusal) throw refusal;
                    while (at >= journal.length) await new Promise(resolve => { wake = resolve; });
                    return { done: false, value: journal[at++] };
                },
                async close() { open.delete(reader); },
            };
        },
        sessions: { byId: id => ({ refresh: async () => {
            reads.push(id);
            return { id, state: states[id] ?? "accepted" };
        } }) },
    };
    return { person: { role, conversation, sessions }, states, open, reads,
        write(kind, sessionId) { journal.push({ kind, sessionId }); wake(); },
        start(id) { states[id] = "active"; this.write("session_started", id); } };
}

test("every person must be told of each of their calls and read it as active", async () => {
    const one = person("one", ["main", "side"]), two = person("two", ["main"]);
    const started = await watchCallStarts([one.person, two.person]);
    const waiting = started({ withinMs: 1000 });
    one.write("connection_ready", "main");
    for (const [who, id] of [[one, "side"], [one, "main"], [two, "main"]]) who.start(id);
    const { calls } = await waiting;
    assert.deepEqual(calls.map(call => [call.role, call.session_id, call.state]),
        [["one", "main", "active"], ["one", "side", "active"], ["two", "main", "active"]]);
    assert.ok(calls.every(call => call.told_after_ms !== null));
    assert.deepEqual([one.reads, two.reads], [["main", "side"], ["main"]], "one read for each call");
    assert.equal(one.open.size + two.open.size, 0, "no reader stays open under the media load");
});

test("a call that only stays accepted is refused with its name, state and person", async () => {
    const one = person("one", ["main", "side"]), started = await watchCallStarts([one.person]);
    one.start("main");
    one.write("connection_ready", "side");
    await assert.rejects(started({ withinMs: 50 }), error => {
        assert.equal(error.code, "call-not-started");
        assert.match(error.message, /side is accepted for one, who was not told of a start$/);
        assert.doesNotMatch(error.message, /main is/);
        assert.equal(error.observation.calls.length, 2);
        assert.deepEqual(one.reads, ["main", "side"], "waiting asks nothing");
        return true;
    });
    assert.equal(one.open.size, 0);
});

test("an active call of which one person was never told is refused", async () => {
    const one = person("one", ["main"]), two = person("two", ["main"], { states: { main: "active" } });
    const started = await watchCallStarts([one.person, two.person]);
    one.start("main");
    await assert.rejects(started({ withinMs: 50 }), /main is active for two, who was not told of a start$/);
});

test("being told of a start does not stand in for an active call", async () => {
    const one = person("one", ["main"]), started = await watchCallStarts([one.person]);
    one.write("session_started", "main");
    await assert.rejects(started({ withinMs: 50 }), /main is accepted for one, who was told of its start$/);
});

test("a start from before the watch, or of somebody else's call, does not count", async () => {
    const one = person("one", ["main"], { states: { main: "active" },
        journal: [{ kind: "session_started", sessionId: "main" }] });
    const started = await watchCallStarts([one.person]);
    one.write("session_started", "other");
    await assert.rejects(started({ withinMs: 50 }), /not told of a start$/);
});

test("a refused reader is reported beside the call it hides", async () => {
    const refusal = Object.assign(Error("gone"), { name: "SdkError", kind: "authorization",
        problem: { code: 403, reason: "text that a provider wrote" } });
    const one = person("one", ["main"], { refusal }), started = await watchCallStarts([one.person]);
    await assert.rejects(started({ withinMs: 50 }), error => {
        assert.equal(error.code, "call-start-unread", "nothing is known about the call itself");
        assert.deepEqual(error.observation.calls[0].failure, { name: "SdkError", kind: "authorization", reason: null });
        assert.deepEqual(error.observation.refused_reads, []);
        return true;
    });
});

test("a reader refused for a moment opens again from its own cursor and stays in the record", async () => {
    const busy = Object.assign(Error("busy"), { certainty: "read-only",
        problem: { code: 503, category: "authorization", reason: "authority_unavailable" } });
    const one = person("one", ["main"]), started = await watchCallStarts([one.person]);
    const events = one.person.conversation.events, cursors = [];
    one.person.conversation.events = (query, options) => {
        cursors.push(query.after);
        const reader = events(query, options);
        return cursors.length > 1 ? reader : { ...reader, async next() { one.start("main"); throw busy; } };
    };
    const { calls, refused_reads } = await started({ withinMs: 1000 });
    assert.equal(calls[0].state, "active");
    assert.deepEqual(cursors, [0, 0]);
    assert.deepEqual(refused_reads.map(entry => [entry.read, entry.times, entry.settled]), [["one reads events", 1, true]]);
    assert.equal(one.open.size, 0);
});

test("nobody is watched without a call", async () => {
    await assert.rejects(watchCallStarts([]));
    await assert.rejects(watchCallStarts([person("one", []).person]));
});
