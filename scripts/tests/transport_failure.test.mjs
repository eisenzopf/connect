import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { operationFailure, reasons, refusalProblem } from "../lib/transport_failure.mjs";

test("recorded native failure keeps original terminal state and public code without private fields", () => {
    const value = operationFailure({ problem: { code: 409, reason: "private-reason", category: "private-category" },
        operation: { operationId: "private-original-operation" }, observation: { state: "failed", revision: 7,
            key: { operationId: "private-original-operation" }, problem: { code: "unavailable", message: "private-description" } } });
    assert.deepEqual(value, { protocol_problem_code: 409,
        original_recorded_observation: { state: "failed", revision: 7, problem_code: "unavailable" } });
    assert.ok(!JSON.stringify(value).includes("private"));
});
test("unknown problem tokens are marked without copying user or provider text", () => {
    const value = operationFailure({ observation: { state: "failed", revision: 1,
        problem: { code: "private-token", message: "private-description" } } });
    assert.deepEqual(value, { original_recorded_observation: { state: "failed", revision: 1, problem_code_unrecognized: true } });
    assert.ok(!JSON.stringify(value).includes("private"));
});
test("missing or malformed observations cannot manufacture a recorded state", () => {
    for (const observation of [null, {}, { state: "private-token", revision: 1 }, { state: "failed", revision: -1 }, { state: "failed", revision: 1.5 }])
        assert.deepEqual(operationFailure({ observation, problem: { code: "private-token" } }), {});
    assert.deepEqual(operationFailure(null), {});
});
test("curation performs no operation methods or recovery calls", () => {
    let invoked = 0;
    const value = operationFailure({ observation: { state: "interrupted", revision: 2 }, status() { invoked++; }, wait() { invoked++; }, toJSON() { invoked++; } });
    assert.deepEqual(value, { original_recorded_observation: { state: "interrupted", revision: 2 } });
    assert.equal(invoked, 0);
});

test("the verified native target-stop code remains visible without private operation fields", () => {
    const value = operationFailure({ observation: { state: "failed", revision: 14,
        key: { operationId: "private-original-operation" }, problem: { code: "native-target-stopped", message: "private-description" } } });
    assert.deepEqual(value, { original_recorded_observation: { state: "failed", revision: 14, problem_code: "native-target-stopped" } });
    assert.ok(!JSON.stringify(value).includes("private"));
});

test("every end that the server records for a device move keeps its code", () => {
    for (const code of ["expired", "refused", "invalid", "provider-failed", "credential-revoked", "uncertain", "target-lost",
        "not-published", "interrupted", "capacity-exceeded", "authority-unavailable", "storage-unavailable"])
        assert.deepEqual(operationFailure({ observation: { state: "failed", revision: 4, problem: { code } } }),
            { original_recorded_observation: { state: "failed", revision: 4, problem_code: code } });
});

test("the known reasons are exactly those of the server's public problem table", async () => {
    const source = await readFile(new URL("../../crates/connect-protocol/src/canonical_http.rs", import.meta.url), "utf8");
    const table = source.slice(source.indexOf("pub const PROBLEMS"), source.indexOf("];", source.indexOf("pub const PROBLEMS")));
    const rows = [...table.matchAll(/\(\s*"[a-z_-]+",\s*\d+,\s*"[a-z]+",\s*"([a-z_]+)",?\s*\)/g)].map(row => row[1]);
    assert.equal(rows.length, [...table.matchAll(/^\s*\(/gm)].length, "every row is read");
    assert.deepEqual([...reasons].sort(), [...new Set(rows), "internal_error"].filter((v, i, all) => all.indexOf(v) === i).sort());
});

test("a refusal keeps a known reason and only marks any other text", () => {
    assert.equal(refusalProblem(Error("local")), null);
    assert.deepEqual(refusalProblem({ problem: { code: 403, category: "auth", reason: "forbidden" } }),
        { code: 403, reason: "forbidden" });
    for (const reason of ["the private text of a provider", "private_token", 7])
        assert.deepEqual(refusalProblem({ problem: { code: 503, reason } }), { code: 503, reason: null, reason_unrecognized: true });
    assert.deepEqual(refusalProblem({ problem: { code: "private" } }), { code: null, reason: null });
});
