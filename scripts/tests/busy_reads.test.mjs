import { test } from "node:test";
import assert from "node:assert/strict";
import { settledRead } from "../lib/busy_reads.mjs";

const refusal = (change = {}) => Object.assign(Error("refused"), { certainty: "read-only",
    problem: { code: 503, category: "authorization", reason: "authority_unavailable" }, ...change });

/** A clock that only the reads and pauses move. */
function reading(answers, timeoutMs = 100) {
    const refused = [], limits = [];
    let at = 0;
    const read = async limit => {
        limits.push(limit);
        at += 10;
        const answer = answers.length > 1 ? answers.shift() : answers[0];
        if (answer instanceof Error) throw answer;
        return answer;
    };
    const done = settledRead("one reads", read, { timeoutMs, refused, now: () => at, pause: async ms => { at += ms; } });
    return { done, refused, limits };
}

test("a read refused twice is repeated within its first limit and recorded", async () => {
    const snapshot = refusal({ problem: { code: 503, category: "state", reason: "session_unavailable" } });
    const { done, refused, limits } = reading([refusal(), snapshot, "page"]);
    assert.equal(await done, "page");
    assert.deepEqual(limits, [100, 70, 40]);
    assert.deepEqual(refused, [{ read: "one reads", times: 2, settled: true, waited_ms: 70, reason: "authority_unavailable" }]);
});

test("a read that stays refused ends with that answer at its first limit", async () => {
    const answer = refusal(), { done, refused, limits } = reading([answer]);
    await assert.rejects(done, error => error === answer);
    assert.deepEqual(limits, [100, 70, 40, 10]);
    assert.equal(refused[0].settled, false);
    assert.equal(refused[0].times, 4);
});

test("a good read leaves nothing", async () => {
    const { done, refused } = reading(["page"]);
    assert.equal(await done, "page");
    assert.deepEqual(refused, []);
});

test("a command and any other answer are final", async () => {
    for (const answer of [refusal({ certainty: "refused" }), refusal({ certainty: "uncertain" }),
        refusal({ operation: { operation_id: "original" } }), refusal({ observation: { state: "original" } }),
        refusal({ problem: { code: 403, category: "authorization", reason: "forbidden" } }),
        refusal({ problem: { code: 503, category: "storage", reason: "storage-unavailable" } }), Error("closed")]) {
        const { done, refused, limits } = reading([answer]);
        await assert.rejects(done, error => error === answer);
        assert.equal(limits.length, 1);
        assert.deepEqual(refused, []);
    }
});
