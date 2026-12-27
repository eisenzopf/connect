// People without a browser in the reference app (G6-075): text messages and a
// telephone, against a real Connect server and the installed Node SDK. The phones
// and the message carrier are simulated on this machine.
//
//   node scripts/check-reference-app-contacts.mjs --consumer DIR --connect FILE --output DIR
//
// DIR is an ordinary npm project below .local with @rudeless/connect installed.
import assert from "node:assert/strict";
import { setTimeout as pause } from "node:timers/promises";
import { rehearse } from "./lib/reference_app_rehearsal.mjs";
await rehearse("connect/reference-app-contacts/1", async ({ start, person, check }) => {
    const app = await start("--assistant", "simulated", "--contacts", "simulated"); check("one-command-setup");
    const desk = async (path, body) => { const answer = await fetch(app.phones + path, body ? { method: "POST", headers: { "X-Parley-Request": "1" }, body: JSON.stringify(body) } : {});
        assert.equal(answer.status, 200, path + " " + (body?.action ?? "")); const value = await answer.json();
        assert.ok(!(value.status >= 300), "Connect refused the carrier's " + body?.action + ": " + value.status); return value; };
    const phone = async name => (await desk("/state")).phones.find(value => value.name === name);
    /** The carrier answers when it likes. This page of the test waits for it. */
    const until = async (read, ready, what, ms = 40000) => { for (const from = Date.now(); Date.now() - from < ms; await pause(150)) { const value = await read(); if (ready(value)) return value; } assert.fail(what); };
    const rings = (state, name = "organizer") => until(() => phone(name), value => (value.call?.state ?? null) === state, name + "'s phone: " + state);
    const owner = await person("owner"), guest = await person("booker"), { press, says, settled, api, shot } = owner;
    await owner.page.goto(app.origin); await says("#notice", "Connected");
    const list = (await api("state", {})).value.conversations; let trip, booking;
    for (const { id } of list) if ((await api("view", { conversationId: id })).value.participants.some(value => value.role === "organizer")) trip = id; else booking = id;
    const open = async (on, id) => { await on.page.locator(`#conversations li[data-conversation="${id}"] button`).click(); await on.says("#conversation-title", /^Conversation$/); };
    await open(owner, trip);
    const write = async (to, text) => { await owner.audience("#message-contacts", [to]); await owner.page.locator("#message").fill(text); await press("Send message"); await says("#timeline", text); await settled(); };
    const lines = async (page = owner.page) => page.locator("#timeline > li").allTextContents();
    if (process.env.PARLEY_REHEARSE !== "calls") {
        // A private message leaves as a text. Handed over, delivered and answered are three facts.
        await write("Organizer", "Can we still get in after 21:00?");
        const text = (await until(() => phone("organizer"), value => value.texts.length > 0, "text on the phone")).texts.at(-1);
        assert.equal(text.text, "Can we still get in after 21:00?"); assert.equal((await phone("booker")).texts.length, 0);
        await says("#timeline", "handed to the phone company, no delivery report yet", 30000); await shot("075-sent");
        await desk("/act", { phone: "organizer", action: "delivered", id: text.id }); await says("#timeline", "delivered to the phone", 30000);
        assert.ok(!(await lines()).some(line => line.startsWith("Organizer to")), "a delivery report is no reply"); check("a-delivered-text-is-not-a-reply");
        await desk("/act", { phone: "organizer", action: "text", text: "Yes, until 22:30 at the side door." });
        await says("#timeline", "Yes, until 22:30 at the side door.", 30000);
        assert.ok((await lines()).some(line => line.startsWith("Organizer to Owner") && line.includes("side door"))); await shot("075-reply");
        check("a-text-reply-comes-from-the-organizer-in-the-same-conversation");
        const seen = (await lines()).length; await desk("/act", { phone: "organizer", action: "repeat" }); await pause(6000);
        assert.equal((await lines()).length, seen); check("a-repeated-report-adds-no-message");
        await guest.page.goto(app.origin); await guest.says("#notice", "Connected"); await guest.page.locator("#actor").getByLabel("Booker", { exact: true }).check(); await guest.says("#notice", "Connected");
        await open(guest, trip); assert.deepEqual(await lines(guest.page), []); check("another-participant-sees-nothing-of-the-private-exchange");
        // The booker has two conversations with the owner. Their text could belong to either.
        const before = await Promise.all([trip, booking].map(async id => (await api("view", { conversationId: id })).value.messages.length));
        await desk("/act", { phone: "booker", action: "text", text: "It is booked." }); await pause(6000);
        assert.deepEqual(await Promise.all([trip, booking].map(async id => (await api("view", { conversationId: id })).value.messages.length)), before);
        check("an-ambiguous-text-is-given-to-no-conversation");
        // After STOP Connect sends no text to this number any more.
        await desk("/act", { phone: "organizer", action: "text", text: "STOP" }); await pause(1500);
        const received = (await phone("organizer")).texts.length;
        await write("Organizer", "One more question about the side door."); await pause(6000);
        assert.equal((await phone("organizer")).texts.length, received); await shot("075-stopped"); check("a-stopped-number-gets-no-text", { shown: (await lines()).at(-1) });
    }
    // The telephone. Ringing is not an answer, and an answer is not yet sound.
    const call = async () => { await press("Ask the assistant to call Organizer"); await settled(); };
    await call(); await rings("ringing"); await says("#takeover-status", "Nobody has answered yet"); await shot("075-ringing");
    await desk("/act", { phone: "organizer", action: "hang-up" }); await says("#timeline", "Nobody took the call", 30000); check("a-declined-call-is-told");
    await desk("/act", { phone: "organizer", action: "switch-off" }); await call();
    await says("#timeline", "It is uncertain whether the phone rang", 45000); await shot("075-uncertain");
    assert.equal((await phone("organizer")).calls, 1, "nothing was dialled again"); await desk("/act", { phone: "organizer", action: "switch-on" }); check("an-uncertain-call-is-told-and-not-repeated");
    await call(); await rings("ringing"); await desk("/act", { phone: "organizer", action: "answer" });
    await says("#takeover-status", "asks you to follow the call", 30000); await shot("075-answered");
    await until(() => desk("/heard?phone=organizer&from=" + (Date.now() - 2000)), value => value.packets > 50 && value.names.assistant > value.packets * 0.8, "the assistant's voice on the phone");
    check("the-phone-hears-the-assistant");
    await desk("/act", { phone: "organizer", action: "hang-up" }); await says("#timeline", "They hung up.", 30000); await settled(); await shot("075-hung-up");
    check("an-early-hang-up-is-told", { outcome: (await lines()).at(-1) });
    // A private word and a takeover with a caller on a telephone.
    await call(); await rings("ringing"); await desk("/act", { phone: "organizer", action: "answer" }); await says("#takeover-status", "asks you to follow the call", 30000);
    const kept = (await phone("organizer")).calls;
    await press("Follow this call"); await says("#takeover-status", "The assistant is speaking with Organizer", 30000); await settled();
    /** The organizer's usable devices in the newest call, as Connect shows them to the owner. */
    const devices = async () => {
        const member = (await api("view", { conversationId: trip })).value.participants.find(value => value.role === "organizer").id;
        return (await app.shows("owner", trip)).filter(item => item.kind === "connection" && item.data.participant_id === member &&
            ["ready", "active"].includes(item.data.state)).map(item => ({ connection: item.data.connection_id, session: item.data.session_id }));
    };
    const listening = await devices();
    /** The assistant's latest operation of a kind, as Connect recorded it. Only who asked for it may read it. */
    const recorded = async command => {
        const id = (await guest.api("state", {})).value.operations.findLast(value => value.command === command).operationId, record = await app.operation("assistant", trip, id);
        assert.equal(record.state, "completed"); assert.equal(record.command_type, command);
        await assert.rejects(app.operation("owner", trip, id), error => error.problem?.code === 403); return record.result;
    };
    await guest.page.goto(app.origin); await guest.says("#notice", "Connected");
    await guest.page.locator("#actor").getByLabel("Assistant (simulated)", { exact: true }).check(); await guest.says("#notice", "Connected");
    /** Whom the phone hears from now on, for a while. */
    const phoneHears = async ms => { const from = Date.now(); await pause(ms); return desk("/heard?phone=organizer&from=" + from); };
    const assistantIsBack = () => until(() => desk("/heard?phone=organizer&from=" + (Date.now() - 1500)), value => value.packets > 40 && value.names.assistant > value.packets * 0.8, "the assistant's voice on the phone again");
    // No is an answer: the caller never stops hearing the assistant.
    await press("Speak privately with the assistant"); await press("Not now"); await says("#takeover-status", "The assistant is speaking with Organizer", 30000); await settled();
    await assistantIsBack(); assert.deepEqual(await devices(), listening); check("a-declined-private-talk-changes-nothing-for-the-phone");
    const aside = async () => {
        await press("Speak privately with the assistant"); await press("Join in private"); await says("#takeover-status", "is on hold and hears neither of you", 30000); await settled();
        await press("Use my microphone"); await owner.plays(["assistant"]);
        const silent = await phoneHears(1500); assert.deepEqual(silent.names, {}); return silent.packets;
    };
    const packets = await aside(); await shot("075-private"); check("the-phone-hears-nothing-of-the-private-talk", { packets });
    await press("Give the call back to the assistant"); await says("#takeover-status", "The assistant has the call back", 30000); await settled();
    await assistantIsBack(); assert.deepEqual(await devices(), listening); assert.equal((await phone("organizer")).calls, kept); check("the-assistant-gets-the-phone-call-back");
    const caller = listening[0].connection, consulted = await recorded("session.consult"), returned = await recorded("session.consult.return");
    const agent = consulted.retained_connection_ids.find(id => id !== caller), [talked] = consulted.admitted_connection_ids;
    assert.deepEqual([consulted.retained_connection_ids.toSorted(), returned.retained_connection_ids.toSorted()], [[agent, caller].toSorted(), [agent, caller].toSorted()]);
    assert.deepEqual([returned.retired_connection_ids, returned.remote_continuing], [[talked], true]);
    check("connects-own-records-keep-both-connections-and-end-the-private-one", { kept: caller, assistant: agent, ended: talked });
    // The owner's page is lost in the middle of the private talk. The caller must not stay on hold.
    await aside(); const lost = Date.now(); await owner.page.goto("about:blank"); await assistantIsBack(); const waited = Date.now() - lost;
    assert.deepEqual([(await phone("organizer")).calls, (await phone("organizer")).call?.state], [kept, "answered"]);
    await owner.page.goto(app.origin); await says("#notice", "Connected"); await open(owner, trip);
    await says("#takeover-status", "The last private talk ended and the call went on without you", 30000); await settled(); assert.deepEqual(await devices(), listening); await shot("075-page-lost");
    check("a-lost-page-gives-the-caller-back-to-the-assistant", { caller_heard_nobody_ms: waited });
    await aside();
    await owner.page.locator("#takeover-agreed").check(); await press("Take over, assistant leaves"); await says("#takeover-status", "You are now speaking with Organizer", 30000); await settled();
    await until(() => desk("/heard?phone=organizer&from=" + (Date.now() - 1500)), value => value.packets > 40 && value.names.owner > value.packets * 0.8, "the owner's voice on the phone"); await owner.plays(["organizer"]);
    const after = await phone("organizer"); assert.deepEqual([after.calls, after.call?.state], [kept, "answered"]); await shot("075-taken-over"); check("the-owner-takes-over-the-same-phone-call");
    const moved = await recorded("session.handoff"); assert.deepEqual([moved.retained_connection_ids, moved.retired_connection_ids], [[caller], [agent]]);
    const people = (await app.shows("owner", trip)).filter(item => item.kind === "session_participant" && item.data.session_id === listening[0].session);
    const mind = (await api("view", { conversationId: trip })).value.participants.find(value => value.role === "assistant").id;
    assert.equal(people.find(item => item.data.participant_id === mind).data.state, "left");
    check("connects-own-records-keep-the-phone-and-end-the-assistants-connection", { kept: caller, ended: agent, native: moved.native_handoff.outgoing });
    const speaking = await devices(); check("connect-shows-the-owner", { before: listening, after: speaking });
    assert.equal(speaking.length, 1); assert.deepEqual(speaking, listening); check("the-owner-sees-the-organizers-one-phone-connection");
});
