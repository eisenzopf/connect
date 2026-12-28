// What the reference app writes when Connect ends a page's own media line because
// the call went to a phone, and the rule a rehearsal holds those lines to.
import assert from "node:assert/strict";

/** From the app's first line about the ended line to its last: it ends at one moment. */
export const LINE_ENDS_MS = 250;
/** How many looks at its line in a row the app lets Connect answer "busy" before it gives the line up. */
export const BUSY_LOOKS = 5;
const TIMING = ["elapsed_ms", "event_loop_active_ms", "event_loop_idle_ms", "process_cpu_user_ms", "process_cpu_system_ms"];

/**
 * The kind of one failure line, or null for a line that an ended media line does
 * not explain. The app notices that the line stopped, and what it still asked of
 * that line is cancelled. Before that, a look at the line that Connect answered
 * with 503 while it changed the call is "busy": the app writes it and looks again.
 * Line numbers are not compared: they move with the app.
 */
export function lineEnded(said) {
    if (said === null || typeof said !== "object" || Array.isArray(said)) return null;
    const { phase, code, name, kind, location, sdk_location: sdk, ...more } = said;
    if (phase === "media-control-supervision")
        return more.status === 503 && code === null && name === "NodeSdkError" && kind === "application" && location === null && sdk?.file === "sdk_helper.js" &&
            Object.keys(more).every(key => key === "status" || (TIMING.includes(key) && Number.isFinite(more[key]))) ? "busy" : null;
    if (Object.keys(more).length || location?.file !== "media.mjs") return null;
    if (phase === undefined && code === "app-media-stopped" && name === "Error" && kind === null && sdk === null) return "stopped";
    if ([undefined, "packet-native-negotiation"].includes(phase) && code === null && name === "NodeSdkError" && kind === "cancelled" &&
        sdk?.file === "node_media_channel.js") return "cancelled";
    return null;
}

/**
 * Every failure line of a whole run, each `{ at, said }`: only the page's line
 * ending, only between `from` (the key) and `until` (the measured change), noticed
 * at least once and all at one moment; before it at most as many busy looks as
 * the app bears. Returns the facts for the report.
 */
export function onlyTheLineEnded(lines, { from, until }) {
    const kinds = lines.map(line => lineEnded(line.said)), shown = JSON.stringify(lines);
    assert.ok(kinds.every(Boolean), "an app failure that the change does not explain: " + shown);
    assert.ok(lines.every(line => Number.isFinite(line.at) && line.at >= from && line.at <= until), "an app failure outside the change: " + shown);
    assert.ok(kinds.includes("stopped"), "the app noticed that the page's line ended: " + shown);
    const ended = lines.filter((_, index) => kinds[index] !== "busy").map(line => line.at), busy = lines.filter((_, index) => kinds[index] === "busy").map(line => line.at);
    const first = Math.min(...ended), last = Math.max(...ended);
    assert.ok(last - first < LINE_ENDS_MS, "the app's lines about the ended line are one moment: " + shown);
    assert.ok(busy.length <= BUSY_LOOKS && busy.every(at => at <= first), "busy looks only before the line ended, and no more than the app bears: " + shown);
    return { stopped: kinds.filter(kind => kind === "stopped").length, cancelled: kinds.filter(kind => kind === "cancelled").length, busyLooks: busy.length,
        firstAfterKeyMs: Math.min(first, ...busy) - from, withinMs: last - first };
}
