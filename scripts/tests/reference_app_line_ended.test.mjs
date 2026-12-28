import assert from "node:assert/strict";
import test from "node:test";
import { BUSY_LOOKS, LINE_ENDS_MS, lineEnded, onlyTheLineEnded } from "../lib/reference_app_line_ended.mjs";

const stopped = () => ({ code: "app-media-stopped", name: "Error", kind: null, location: { file: "media.mjs", line: 5, column: 44 }, sdk_location: null });
const cancelled = () => ({ code: null, name: "NodeSdkError", kind: "cancelled", location: { file: "media.mjs", line: 74, column: 29 },
    sdk_location: { file: "node_media_channel.js", line: 11, column: 12 } });
const busy = () => ({ phase: "media-control-supervision", elapsed_ms: 15, event_loop_active_ms: 6, event_loop_idle_ms: 10, process_cpu_user_ms: 4, process_cpu_system_ms: 1,
    status: 503, code: null, name: "NodeSdkError", kind: "application", location: null, sdk_location: { file: "sdk_helper.js", line: 385, column: 25 } });
const window = { from: 1000, until: 3000 };
const run = (...lines) => onlyTheLineEnded(lines, window);

test("the lines of a page's ended line are named, wherever in the file they come from", () => {
    assert.equal(lineEnded(stopped()), "stopped");
    assert.equal(lineEnded(cancelled()), "cancelled");
    assert.equal(lineEnded({ phase: "packet-native-negotiation", ...cancelled() }), "cancelled");
    assert.equal(lineEnded({ ...cancelled(), location: { file: "media.mjs", line: 227, column: 21 } }), "cancelled");
});

test("a run with only these lines at the change gives its facts", () => {
    assert.deepEqual(run({ at: 1500, said: cancelled() }, { at: 1504, said: stopped() }), { stopped: 1, cancelled: 1, busyLooks: 0, firstAfterKeyMs: 500, withinMs: 4 });
    assert.deepEqual(run({ at: 1000, said: stopped() }, { at: 1000 + LINE_ENDS_MS - 1, said: stopped() }, { at: 1001, said: cancelled() }, { at: 1002, said: cancelled() }),
        { stopped: 2, cancelled: 2, busyLooks: 0, firstAfterKeyMs: 0, withinMs: LINE_ENDS_MS - 1 });
});

test("every other kind, field or file is no ended line", () => {
    const wrong = [
        null, "PARLEY_APP_FAILURE", [], {}, { unreadable: "PARLEY_APP_FAILURE {" },
        { ...stopped(), code: "app-media-network" }, { ...stopped(), code: null }, { ...stopped(), name: "NodeSdkError" }, { ...stopped(), kind: "cancelled" },
        { ...stopped(), sdk_location: { file: "node_media_channel.js", line: 11, column: 12 } }, { ...stopped(), phase: "packet-native-negotiation" },
        { ...stopped(), location: null }, { ...stopped(), location: { file: "gateway.mjs", line: 5, column: 44 } }, { ...stopped(), extra: true },
        { ...cancelled(), kind: "deadline" }, { ...cancelled(), kind: "application" }, { ...cancelled(), kind: null }, { ...cancelled(), code: "app-media-stopped" },
        { ...cancelled(), name: "Error" }, { ...cancelled(), sdk_location: null }, { ...cancelled(), sdk_location: { file: "node_client.js", line: 11, column: 12 } },
        { ...cancelled(), location: null }, { ...cancelled(), location: { file: "assistant.mjs", line: 74, column: 29 } },
        { ...cancelled(), phase: "media-control-supervision" }, { ...busy(), status: 500 }, { ...busy(), status: 403 }, { ...busy(), status: undefined },
        { ...busy(), kind: "deadline" }, { ...busy(), code: "app-media-stopped" }, { ...busy(), name: "Error" }, { ...busy(), location: { file: "media.mjs", line: 5, column: 44 } },
        { ...busy(), sdk_location: null }, { ...busy(), sdk_location: { file: "node_media_channel.js", line: 11, column: 12 } }, { ...busy(), extra: 1 },
        { ...busy(), elapsed_ms: "15" }, { ...busy(), phase: "open-current-snapshot" }, { ...cancelled(), phase: "open-native-negotiation" }, { ...cancelled(), problem: { code: 503 } },
    ];
    for (const said of wrong) {
        assert.equal(lineEnded(said), null, JSON.stringify(said));
        assert.throws(() => run({ at: 1500, said: stopped() }, { at: 1501, said }), /does not explain/, JSON.stringify(said));
    }
});

test("a line at any other time fails the run", () => {
    for (const at of [999, 3001, 0, Number.NaN, undefined])
        assert.throws(() => run({ at: 1500, said: stopped() }, { at, said: cancelled() }), /outside the change/, String(at));
    assert.throws(() => run({ at: 1500, said: stopped() }, { at: 1500 + LINE_ENDS_MS, said: cancelled() }), /one moment/);
    assert.throws(() => run({ at: 1500 + LINE_ENDS_MS, said: cancelled() }, { at: 1500, said: stopped() }), /one moment/);
});

test("a run in which the app did not notice the ended line fails", () => {
    assert.throws(() => run(), /noticed/);
    assert.throws(() => run({ at: 1500, said: cancelled() }, { at: 1501, said: cancelled() }), /noticed/);
});

test("busy looks while Connect changes the call are named, and none passes unless a number is allowed", () => {
    const allowing = (busyLooks, ...lines) => onlyTheLineEnded(lines, { ...window, busyLooks });
    assert.equal(lineEnded(busy()), "busy");
    assert.equal(lineEnded({ phase: "media-control-supervision", status: 503, code: null, name: "NodeSdkError", kind: "application", location: null,
        sdk_location: { file: "sdk_helper.js", line: 1, column: 1 } }), "busy");
    assert.throws(() => run({ at: 1100, said: busy() }, { at: 1622, said: cancelled() }, { at: 1627, said: stopped() }), /busy answers to the app's look at its line: 1, allowed 0/);
    assert.deepEqual(allowing(1, { at: 1100, said: busy() }, { at: 1622, said: cancelled() }, { at: 1627, said: stopped() }),
        { stopped: 1, cancelled: 1, busyLooks: 1, firstAfterKeyMs: 100, withinMs: 5 });
    const looks = count => Array.from({ length: count }, (_, index) => ({ at: 1100 + 10 * index, said: busy() }));
    assert.equal(allowing(BUSY_LOOKS, ...looks(BUSY_LOOKS), { at: 2900, said: stopped() }).busyLooks, BUSY_LOOKS);
    assert.throws(() => allowing(2, ...looks(3), { at: 2900, said: stopped() }), /busy answers to the app's look at its line: 3, allowed 2/);
    assert.throws(() => allowing(BUSY_LOOKS, { at: 1500, said: stopped() }, { at: 1501, said: busy() }), /only before the line ended/);
    assert.throws(() => allowing(BUSY_LOOKS, { at: 999, said: busy() }, { at: 1500, said: stopped() }), /outside the change/);
    assert.throws(() => allowing(BUSY_LOOKS, { at: 1100, said: busy() }), /noticed/);
    for (const number of [BUSY_LOOKS + 1, -1, 1.5, "1", null]) assert.throws(() => allowing(number, { at: 1500, said: stopped() }), /allowed busy looks/);
});
