// The device change of the reference app in the order of its journey (G6-077):
// the assistant calls the organizer on a telephone, the owner speaks with the
// assistant in private, takes the call over in the browser and then goes on at
// their own phone. The organizer's phone is called once and keeps its call.
//
//   node scripts/check-reference-app-journey-move.mjs --consumer DIR --connect FILE --output DIR
//
// A run in which Connect answers "busy" to the app's look at its own line fails:
// that is a fault of the server. Only to look past that known fault,
// `--known-busy-answers N --known-fault "its name or record"` lets up to N of them
// pass, and the report then says so. A run that qualifies a task gives neither.
//
// DIR is an ordinary npm project below .local with @rudeless/connect installed.
// It needs a Connect that changes a device beside a phone which it called.
import assert from "node:assert/strict";
import { setTimeout as pause } from "node:timers/promises";
import { onlyTheLineEnded } from "./lib/reference_app_line_ended.mjs";
import { rehearse } from "./lib/reference_app_rehearsal.mjs";
/** How long the two phones must speak after the change without a break. */
const HOLD_MS = 70_000;
/** The longest silence that a call may have beside a change that fails, and once
 * the phones have it: the gate's own limit for a call that nobody touches. */
const STEADY_MS = 200;
/** The longest silence in either direction while the call goes to the phone. */
const SWITCH_MS = 1000;
<<<<<<< HEAD
await rehearse("connect/reference-app-journey-move/1", async ({ start, person, check, appLines, options, passedWith }) => {
    const busyLooks = options["known-busy-answers"] === undefined ? 0 : Number(options["known-busy-answers"]), fault = options["known-fault"];
    assert.ok(Number.isInteger(busyLooks) && busyLooks >= 0, "--known-busy-answers takes a whole number");
    assert.ok(busyLooks > 0 ? typeof fault === "string" && fault.trim().length >= 8 : fault === undefined, "--known-busy-answers above 0 and --known-fault with its name go together");
=======
/** The page's line ends at one moment: the longest time from the app's first line about it to its last. */
const LINE_ENDS_MS = 250;
/** What the app writes when Connect ends the page's own line because the call went
 * to the phone: it notices that the line stopped, and what it still asked of that
 * line is cancelled. How many requests were under way differs from run to run. */
const LINE_ENDED = line => {
    const { phase, code, name, kind, location, sdk_location: sdk, ...more } = line.said;
    if (Object.keys(more).length || location?.file !== "media.mjs") return null;
    if (phase === undefined && code === "app-media-stopped" && name === "Error" && kind === null && sdk === null) return "stopped";
    if ([undefined, "packet-native-negotiation"].includes(phase) && code === null && name === "NodeSdkError" && kind === "cancelled" &&
        sdk?.file === "node_media_channel.js") return "cancelled";
    return null;
};
await rehearse("connect/reference-app-journey-move/1", async ({ start, person, check, appLines }) => {
>>>>>>> 1282951d39601bb9b08da55c8b028437ea40f693
    const app = await start("--assistant", "simulated", "--contacts", "simulated"); check("one-command-setup");
    const desk = async (path, body) => {
        const answer = await fetch(app.phones + path, body ? { method: "POST", headers: { "X-Parley-Request": "1" }, body: JSON.stringify(body) } : {});
        assert.equal(answer.status, 200, path + " " + (body?.action ?? "")); return answer.json();
    };
    const phone = async name => (await desk("/state")).phones.find(value => value.name === name), act = (name, action, more) => desk("/act", { phone: name, action, ...more });
    const heard = (name, from) => desk("/heard?phone=" + name + "&from=" + from);
    const until = async (read, ready, what, ms = 40000) => {
        let last; for (const from = Date.now(); Date.now() - from < ms; await pause(150)) { last = await read(); if (ready(last)) return last; }
        assert.fail("not in time: " + what + ", last " + JSON.stringify(last));
    };
    const rings = (name, state) => until(() => phone(name), value => (value.call?.state ?? null) === state, name + "'s phone: " + state);
    /** One voice alone, on one phone, for a while. */
    const hears = (name, voice) => until(() => heard(name, Date.now() - 1500), value => value.packets > 40 && value.names[voice] > value.packets * 0.8 &&
        Object.keys(value.names).every(key => key === voice), voice + " alone on " + name + "'s phone");
    const owner = await person("owner"), { page, press, says, settled, api, shot } = owner;
    await page.goto(app.origin); await says("#notice", "Connected");
    let trip; for (const { id } of (await api("state", {})).value.conversations)
        if ((await api("view", { conversationId: id })).value.participants.some(value => value.role === "organizer")) trip = id;
    await page.locator(`#conversations li[data-conversation="${trip}"] button`).click(); await says("#conversation-title", /^Conversation$/);
    const view = async () => (await api("view", { conversationId: trip })).value, session = async () => (await view()).sessions.at(-1);
    const member = (await view()).participants.find(value => value.role === "organizer").id;
    /** The organizer's usable devices and their call, as Connect shows them to the owner. */
    const organizer = async () => (await app.shows("owner", trip)).filter(item => item.kind === "connection" && item.data.participant_id === member &&
        ["ready", "active"].includes(item.data.state)).map(item => ({ connection: item.data.connection_id, session: item.data.session_id }));

    // The assistant calls the organizer's telephone. The owner follows, talks in private and takes over.
    await press("Ask the assistant to call Organizer"); await settled(); await rings("organizer", "ringing"); await act("organizer", "answer");
    await says("#takeover-status", "asks you to follow the call", 30000); await press("Follow this call");
    await says("#takeover-status", "The assistant is speaking with Organizer", 30000); await settled(); await hears("organizer", "assistant");
    const kept = await organizer(); assert.equal(kept.length, 1);
    await press("Speak privately with the assistant"); await press("Join in private"); await says("#takeover-status", "is on hold and hears neither of you", 30000); await settled();
    await press("Use my microphone"); await owner.plays(["assistant"]);
    const aside = Date.now(); await pause(1500); assert.deepEqual((await heard("organizer", aside)).names, {});
    await page.locator("#takeover-agreed").check(); await press("Take over, assistant leaves");
    await says("#takeover-status", "You are now speaking with Organizer", 30000); await settled();
    await owner.plays(["organizer"]); await hears("organizer", "owner"); assert.deepEqual(await organizer(), kept);
    await shot("077-taken-over"); check("the-owner-took-over-the-organizers-phone-call", { kept: kept[0] });

    // Every way in which the owner's phone does not take the call leaves it in the browser.
    const calls = async () => { await press("Continue on my phone"); await rings("owner", "ringing"); await says("#connections", "Your phone is being called"); await settled(); };
    const outcome = async () => { await says("#connections", /did not switch to your phone|has not switched/, 60000); return (await session()).device.step; };
    const within = (gaps, limit) => assert.ok(Object.values(gaps).every(ms => ms < limit), "silence over " + limit + " ms: " + JSON.stringify(gaps));
    /** Neither the call nor the sound in it changed since `from`. */
    const stays = async (name, from, shown) => {
        await rings("owner", null); await settled(); await owner.plays(["organizer"]); await hears("organizer", "owner"); assert.deepEqual(await organizer(), kept);
        const spoken = await heard("organizer", from); assert.deepEqual(Object.keys(spoken.names), ["owner"]);
        assert.deepEqual(await owner.heardSince(from), ["organizer"]); assert.equal((await phone("organizer")).calls, 1);
        const gaps = { organizerWithoutOwnerMs: spoken.voices.owner.longestGapMs, ownerWithoutOrganizerMs: await owner.without("organizer", from) };
        within(gaps, STEADY_MS); check(name, { ...(shown ? { shown } : {}), ...gaps });
    };
    let from = Date.now(); await calls(); await shot("077-ringing"); await press("Stay on this device"); await says("#connections", "You stayed on this device"); await stays("cancelled", from);
    from = Date.now(); await calls(); await act("owner", "hang-up"); await stays("declined", from, await outcome());
    from = Date.now(); await calls(); await stays("no-answer", from, await outcome());
    from = Date.now(); await calls(); await act("owner", "answer"); await stays("voicemail-without-a-key", from, await outcome());
    from = Date.now(); await calls(); await act("owner", "answer"); await rings("owner", "answered"); await pause(2000);
    for (const key of ["9", "9"]) await act("owner", "key", { key }); await stays("wrong-key", from, await outcome());

    // The right key. Before it the organizer's voice is not on the owner's phone.
    const mine = (await view()).connections.find(value => value.sessionId === kept[0].session && ["ready", "active"].includes(value.state)).id;
    from = Date.now(); await calls(); await act("owner", "answer"); await rings("owner", "answered"); await owner.plays(["organizer"]); await hears("organizer", "owner");
    assert.equal((await heard("owner", from)).names.organizer ?? 0, 0, "the call is not on the phone before the key");
    assert.deepEqual(appLines(), [], "the app reported no failure before the key");
    const pressed = Date.now(); await act("owner", "key", { key: "1" });
    await says("#connections", "You are speaking on your phone", 30000).catch(async error => assert.fail(`${error.message}; the change is ${(await session()).device?.step}`));
    await hears("owner", "organizer"); await hears("organizer", "owner"); await page.waitForFunction(() => document.querySelector("#media-status").dataset.state === "stopped");
    assert.deepEqual(await organizer(), kept); assert.equal((await phone("organizer")).calls, 1); await shot("077-switched");
    const last = await page.evaluate(() => window.__heard.findLast(entry => entry.names.includes("organizer")).at);
    const [toOrganizer, toOwner] = [(await heard("organizer", pressed)).voices.owner, (await heard("owner", pressed)).voices.organizer];
    const gaps = { organizerWithoutOwnerMs: toOrganizer.longestGapMs, ownerWithoutOrganizerMs: Math.max(0, toOwner.first - last) };
    within(gaps, SWITCH_MS); check("the-owners-phone-takes-the-call-beside-the-organizers", { kept: kept[0], ...gaps, keyToPhoneMs: toOwner.first - pressed });
    const moved = Date.now();

    // An older page cannot take the call back, and the phones speak on.
    const refused = async action => { const answer = await api("command", { key: "test_" + crypto.randomUUID(), action }); assert.ok(answer.status !== 200 || answer.value.error, JSON.stringify(answer)); return answer.value.error.code; };
    const ids = { conversationId: trip, sessionId: kept[0].session }, held = Date.now();
    const codes = [await refused({ type: "connection.update", ...ids, connectionId: mine, action: "unmute" }), await refused({ type: "device.phone", ...ids, connectionId: mine }),
        await refused({ type: "connection.offer", ...ids, medium: "voice" })];
    check("an-older-page-cannot-take-the-call-back", { codes });
    let longest = { organizerWithoutOwnerMs: 0, ownerWithoutOrganizerMs: 0 };
    // The simulated phones remember one minute, so the hold is read in overlapping parts.
    for (let begin = held; begin < held + HOLD_MS; begin += 9000) {
        await pause(Math.max(0, begin + 10000 - Date.now())); const [one, other] = [await heard("organizer", begin), await heard("owner", begin)];
        assert.deepEqual([Object.keys(one.names), Object.keys(other.names)], [["owner"], ["organizer"]]);
        longest = { organizerWithoutOwnerMs: Math.max(longest.organizerWithoutOwnerMs, one.voices.owner.longestGapMs), ownerWithoutOrganizerMs: Math.max(longest.ownerWithoutOrganizerMs, other.voices.organizer.longestGapMs) };
    }
    const spoke = Date.now() - held; assert.ok(spoke >= HOLD_MS); assert.deepEqual(await organizer(), kept); assert.equal((await phone("organizer")).calls, 1);
    within(longest, STEADY_MS); check("the-two-phones-keep-speaking", { ms: spoke, ...longest });

    // The voice ends for both phones. The conversation stays.
    await press("End session"); await rings("owner", null); await rings("organizer", null); await settled();
    const after = await view(); assert.equal(after.conversation.closed, false); assert.equal(after.sessions.find(value => value.id === kept[0].session).state, "ended");
    await shot("077-ended"); check("ending-the-voice-keeps-the-conversation");

    // The app's failure lines of the whole run: only the page's line ending, and only while the call went to the phone.
<<<<<<< HEAD
    const lines = onlyTheLineEnded(appLines(), { from: pressed, until: moved, busyLooks });
    check("the-app-reported-only-the-pages-line-ending-at-the-change", lines);
    if (lines.busyLooks) passedWith(`passed with ${lines.busyLooks} busy answer${lines.busyLooks > 1 ? "s" : ""} at the app, known server fault: ${fault.trim()}`);
=======
    const lines = appLines(), kinds = lines.map(LINE_ENDED);
    assert.ok(kinds.every(Boolean) && lines.every(line => line.at >= pressed && line.at <= moved), "an app failure that the change does not explain: " + JSON.stringify(lines));
    assert.ok(kinds.includes("stopped"), "the app noticed that the page's line ended");
    assert.ok(lines.at(-1).at - lines[0].at < LINE_ENDS_MS, "the app's lines are one moment: " + JSON.stringify(lines));
    check("the-app-reported-only-the-pages-line-ending-at-the-change", { stopped: kinds.filter(kind => kind === "stopped").length,
        cancelled: kinds.filter(kind => kind === "cancelled").length, firstAfterKeyMs: lines[0].at - pressed, withinMs: lines.at(-1).at - lines[0].at });
>>>>>>> 1282951d39601bb9b08da55c8b028437ea40f693
});
