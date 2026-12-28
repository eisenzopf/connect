// Closed backend diagnostics. Never serialize exception messages, arbitrary
// properties, command inputs, credentials, resource IDs or full filesystem paths.
export function appDiagnostic(error, context) {
    const kinds = ["validation", "configuration", "authentication", "authorization", "deadline", "cancelled",
        "protocol", "remote-error", "transport-uncertain", "unsupported", "conflict", "resync-required", "application"];
    const local = ["invalid-app-intent", "different-operation-observation", "stale-operation-observation",
        "different-operation-result", "original-operation-needs-recovery", "invalid-app-transition", "corrupt-app-state"];
    const code = typeof error?.code === "string" && (/^app-[a-z-]{1,48}$/.test(error.code) || local.includes(error.code)) ? error.code : null;
    const location = /\/app\/([a-z_]+\.mjs):(\d+):(\d+)/.exec(String(error?.stack));
    const sdk = /\/node_modules\/@rudeless\/connect\/dist\/(node_connections|node_media|node_sdk|sdk_helper|node_receipts|canonical_http|node_media_channel)\.js:(\d+):(\d+)/.exec(String(error?.stack));
    const phase = ["open-current-snapshot", "open-native-negotiation", "packet-current-connection", "packet-native-negotiation", "media-control-supervision",
        "assistant-incoming", "assistant-call", "assistant-media"].includes(context?.phase) ? context.phase : null;
    // The SDK's own closed error code, never its text.
    const problem = error?.name === "ConnectError" && /^[a-z][a-z-]{0,47}$/.test(error.code) ? error.code : null;
    const status = Number.isInteger(error?.problem?.code) && error.problem.code >= 400 && error.problem.code < 600 ? error.problem.code : null;
    // What Connect named as its reason for refusing, in its own closed words. The SDK
    // hands on no text of the answer, and anything that is not such a word stays out.
    const word = value => typeof value === "string" && /^[a-z][a-z0-9_-]{0,63}$/.test(value) ? value : null;
    const refused = status ? { category: word(error.problem.category), reason: word(error.problem.reason) } : {};
    const timing = {};
    if (phase) for (const [field, key] of Object.entries({ elapsed_ms: "elapsedMs", total_elapsed_ms: "totalElapsedMs",
        event_loop_active_ms: "eventLoopActiveMs", event_loop_idle_ms: "eventLoopIdleMs",
        process_cpu_user_ms: "cpuUserMs", process_cpu_system_ms: "cpuSystemMs" })) {
        const value = context?.[key];
        if (Number.isSafeInteger(value) && value >= 0 && value <= 60000) timing[field] = value;
    }
    return { ...(phase ? { phase, ...timing } : {}), ...(problem ? { problem } : {}), ...(status ? { status, ...refused } : {}), code, name: ["Error", "TypeError", "RangeError", "NodeSdkError"].includes(error?.name) ? error.name : null,
        kind: kinds.includes(error?.kind) ? error.kind : null,
        location: location ? { file: location[1], line: Number(location[2]), column: Number(location[3]) } : null,
        sdk_location: sdk ? { file: sdk[1] + ".js", line: Number(sdk[2]), column: Number(sdk[3]) } : null };
}
