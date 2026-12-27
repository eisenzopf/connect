// A person changes the device in a running call of the reference app (G6-077):
// from the browser to their own phone and back, with every way in which the
// phone does not take the call, against a real Connect server and the installed
// Node SDK. The phone is simulated on this machine.
//
//   node scripts/check-reference-app-devices.mjs --consumer DIR --connect FILE --output DIR
//
// DIR is an ordinary npm project below .local with @rudeless/connect installed.
import assert from "node:assert/strict";
import { setTimeout as pause } from "node:timers/promises";
import { rehearse } from "./lib/reference_app_rehearsal.mjs";
await rehearse("connect/reference-app-devices/1", async ({ start, person, check }) => {
    const app = await start("--assistant", "simulated", "--contacts", "simulated"); check("one-command-setup");
    const desk = async (path, body) => { const answer = await fetch(app.phones + path, body ? { method: "POST", headers: { "X-Parley-Request": "1" }, body: JSON.stringify(body) } : {});
        assert.equal(answer.status, 200, path + " " + (body?.action ?? "")); return answer.json(); };
    const phone = async () => (await desk("/state")).phones.find(value => value.name === "owner"), act = (action, more) => desk("/act", { phone: "owner", action, ...more });
    const until = async (read, ready, what, ms = 40000) => { let last; for (const from = Date.now(); Date.now() - from < ms; await pause(150)) { last = await read(); if (ready(last)) return last; } assert.fail("not in time: " + what + ", last " + JSON.stringify(last)); };
    const rings = state => until(phone, value => (value.call?.state ?? null) === state, "the owner's phone: " + state);
    const hears = name => until(() => desk("/heard?phone=owner&from=" + (Date.now() - 1500)), value => value.packets > 40 && value.names[name] > value.packets * 0.8, name + " on the owner's phone");
    const owner = await person("owner"), guest = await person("booker"), { press, says, settled, api, shot } = owner;
    for (const [who, label] of [[owner, "Owner"], [guest, "Booker"]]) {
        await who.page.goto(app.origin); await who.says("#notice", "Connected");
        await who.page.locator("#actor").getByLabel(label, { exact: true }).check(); await who.says("#notice", "Connected");
    }
    let trip, booking; for (const { id } of (await api("state", {})).value.conversations)
        if ((await api("view", { conversationId: id })).value.participants.some(value => value.role === "assistant")) trip = id; else booking = id;
    const open = async (id) => { for (const who of [owner, guest]) { await who.page.locator(`#conversations li[data-conversation="${id}"] button`).click(); await who.says("#conversation-title", /^Conversation$/); } };
    const latest = async (who, id) => (await who.api("view", { conversationId: id })).value;
    /** The other person's device and the call itself, before and after a change. */
    const other = async id => { const view = await latest(guest, id), session = view.sessions.at(-1); return { session: session.id, state: session.state,
        connection: view.connections.find(value => value.sessionId === session.id && ["ready", "active"].includes(value.state))?.id }; };
    const refused = async (action) => { const answer = await api("command", { key: "test_" + crypto.randomUUID(), action }); assert.ok(answer.status !== 200 || answer.value.error, JSON.stringify(answer)); return answer.value.error.code; };

    /** Ringing is shown, and is not yet a change of device. */
    const calls = async () => { await press("Continue on my phone"); await rings("ringing"); await says("#connections", "Your phone is being called"); await settled(); };
    /** The page and the phone in one call, whoever began it. */
    async function toThePhone(id, name) {
        const before = await other(id), mine = (await latest(owner, id)).connections.find(value => value.sessionId === before.session && ["ready", "active"].includes(value.state)).id;
        await calls(); await shot(name + "-ringing");
        await act("answer"); await rings("answered"); await owner.plays(["booker"]); await guest.plays(["owner"]);
        const early = await desk("/heard?phone=owner&from=" + (Date.now() - 1000)); assert.equal(early.names.booker ?? 0, 0, "the call is not on the phone before the key");
        await act("key", { key: "1" });
        // A change that takes long keeps the call; it still has to end. Say how it did.
        const step = async () => (await latest(owner, id)).sessions.find(value => value.id === before.session).device?.step, late = Date.now();
        await says("#connections", "You are speaking on your phone", 30000).catch(async error => {
            const ended = await until(step, value => value !== "calling", "the end of the change", 90000);
            assert.fail(`${error.message}; the change ended as ${ended} after ${Date.now() - late} ms`); });
        await shot(name + "-switched");
        await hears("booker"); await guest.plays(["owner"]); assert.deepEqual(await other(id), before);
        await owner.page.waitForFunction(() => document.querySelector("#media-status").dataset.state === "stopped");
        return { before, mine };
    }

    // The owner calls the booking desk. Both are in a browser.
    await open(booking);
    await owner.audience("#invite-contacts", ["Booker"]); await owner.page.locator("#medium").selectOption("voice"); await press("Invite"); await settled();
    await guest.press("Accept"); await guest.settled();
    for (const who of [owner, guest]) { await who.press("Join audio"); await who.settled(); }
    for (const [who, peer] of [[owner, "Booker"], [guest, "Owner"]]) { await who.page.getByRole("button", { name: "Listen to " + peer }).click({ timeout: 30000 }); await who.settled(); await who.press("Start microphone"); }
    await owner.plays(["booker"]); await guest.plays(["owner"]); const start0 = await other(booking); check("two-browsers-speak");

    // Every way in which the phone does not take the call leaves it here.
    const ended = async () => { await says("#connections", /did not switch to your phone|has not switched/, 45000); return (await latest(owner, booking)).sessions.at(-1).device.step; };
    const stays = async (what, shown) => { await owner.plays(["booker"]); await guest.plays(["owner"]); assert.deepEqual(await other(booking), start0); check(what, shown && { shown }); };
    await calls(); await press("Stay on this device");
    await rings(null); await says("#connections", "You stayed on this device"); await settled(); await shot("077-cancelled"); await stays("a-cancelled-change-stops-the-ringing");
    await calls(); await act("hang-up"); const declined = await ended(); await settled(); await shot("077-declined"); await stays("a-declined-phone-changes-nothing", declined);
    await calls(); const unanswered = await ended(); await rings(null); await settled(); await stays("an-unanswered-phone-changes-nothing", unanswered);
    await calls(); await act("answer"); await rings("answered"); await pause(3000); await act("key", { key: "9" }); await act("key", { key: "9" });
    const mailbox = await ended(); await rings(null); await settled(); await shot("077-wrong-key"); await stays("a-mailbox-or-a-wrong-key-changes-nothing", mailbox);

    // The right key switches once. An older page cannot take the call back.
    const { before, mine } = await toThePhone(booking, "077"); check("the-phone-takes-the-call-and-the-other-person-keeps-theirs", before);
    const ids = { conversationId: booking, sessionId: before.session }, codes = [await refused({ type: "connection.update", ...ids, connectionId: mine, action: "unmute" }),
        await refused({ type: "device.phone", ...ids, connectionId: mine }), await refused({ type: "connection.offer", ...ids, medium: "voice" })];
    await owner.page.reload(); await says("#notice", "Connected"); await owner.page.locator(`#conversations li[data-conversation="${booking}"] button`).click(); await says("#connections", "You are speaking on your phone");
    await hears("booker"); await guest.plays(["owner"]); assert.equal((await phone()).calls, 5); check("an-older-page-cannot-take-the-call-back", { codes });

    // Back to the browser: the person hangs up on the phone, the conversation and the call stay.
    await act("hang-up"); await rings(null); await press("Join audio"); await settled(); await owner.page.getByRole("button", { name: "Listen to Booker" }).waitFor({ timeout: 30000 });
    await press("Listen to Booker"); await settled(); await press("Start microphone"); await owner.plays(["booker"]);
    // The owner's browser is a new device in the call, so who stayed chooses it once more.
    await guest.press("Listen to Owner"); await guest.settled(); await guest.press("Start microphone"); await owner.plays(["booker"]); await guest.plays(["owner"]);
    assert.deepEqual(await other(booking), before); await shot("077-back"); check("back-in-the-browser-in-the-same-call");
    await press("End session"); await settled();

    // The same after the owner has taken a call over from the assistant.
    await open(trip); await press("Ask the assistant to call Booker"); await settled();
    await guest.press("Accept"); await guest.settled(); await guest.press("Join audio"); await guest.settled();
    await guest.page.getByRole("button", { name: "Listen to Assistant (simulated)" }).click({ timeout: 30000 }); await guest.settled(); await guest.press("Start microphone");
    await press("Follow this call"); await says("#takeover-status", "The assistant is speaking with Booker", 30000); await settled();
    await press("Speak privately with the assistant"); await press("Join in private"); await says("#takeover-status", "is on hold and hears neither of you", 30000); await settled();
    await press("Use my microphone"); await owner.plays(["assistant"]);
    await owner.page.locator("#takeover-agreed").check(); await press("Take over, assistant leaves"); await says("#takeover-status", "You are now speaking with Booker", 30000); await settled();
    await owner.plays(["booker"]); await guest.plays(["owner"]); check("the-owner-took-over-from-the-assistant");
await says("#connections", "A call that you took over cannot continue on your phone"); assert.equal(await owner.page.getByRole("button", { name: "Continue on my phone" }).count(), 0);
    await shot("077-after-takeover"); check("a-taken-over-call-offers-no-change-to-the-phone");
    await press("End session"); await settled();

    // Three people. The organizer's phone rings as well; they decline there and use a browser.
    const third = await person("organizer"), people = [owner, guest, third];
    await open(booking); await press("Add Organizer"); await says("#participants", "Organizer"); await settled();
    await third.page.goto(app.origin); await third.says("#notice", "Connected");
    await third.page.locator("#actor").getByLabel("Organizer", { exact: true }).check(); await third.says("#notice", "Connected");
    await third.page.locator(`#conversations li[data-conversation="${booking}"] button`).click(); await third.says("#conversation-title", /^Conversation$/);
    await owner.audience("#invite-contacts", ["Booker", "Organizer"]); await owner.page.locator("#medium").selectOption("voice"); await press("Invite"); await settled();
    for (const who of [guest, third]) { await who.press("Accept"); await who.settled(); }
    await until(async () => (await desk("/state")).phones.find(value => value.name === "organizer"), value => value.call?.state === "ringing", "the organizer's phone");
    await desk("/act", { phone: "organizer", action: "hang-up" });
    for (const who of people) { await who.press("Join audio"); await who.settled(); }
    await says("#connections", "Only a call between two can continue on your phone"); assert.equal(await owner.page.getByRole("button", { name: "Continue on my phone" }).count(), 0);
    await shot("077-three-people"); check("a-call-with-three-people-offers-no-change-to-the-phone");
});
