// Follow-up and restart in the reference app (G6-078), against a real Connect
// server and the installed Node SDK. Everybody is simulated on this machine.
//
//   node scripts/check-reference-app-continuity.mjs --consumer DIR --connect FILE --output DIR
//
// DIR is an ordinary npm project below .local with @rudeless/connect installed.
import assert from "node:assert/strict";
import { rehearse } from "./lib/reference_app_rehearsal.mjs";
await rehearse("connect/reference-app-continuity/1", async ({ start, person, check }) => {
    const flags = ["--assistant", "simulated"]; let app = await start(...flags);
    const owner = await person("owner"), guest = await person("organizer"), { page, press, says, settled, audience, api, shot } = owner;
    const back = async (on = owner) => { await on.page.goto(app.origin); await on.says("#notice", "Connected"); };
    const open = async (on = owner) => { await on.press("Conversation 1"); await on.says("#conversation-title", /^Conversation$/); };
    const send = async (to, text) => { await audience("#message-contacts", to); await page.locator("#message").fill(text); await press("Send message"); await says("#timeline", text); await settled(); };
    await back(); await audience("#create-contacts", ["Assistant (simulated)", "Organizer"]); await press("Create conversation"); await says("#conversation-title", /^Conversation$/); await settled();
    const cid = (await api("state", {})).value.conversations[0].id, view = async (on = owner) => (await on.api("view", { conversationId: cid })).value;
    await send(["Assistant (simulated)"], "Please check my arrival time.");
    // The call ends. The conversation, its records and what came of the call stay.
    const talk = async () => { await press("Call the assistant"); await says("#assistant-status", "The assistant answered", 30000); await settled();
        await press("Join with audio"); await says("#assistant-status", "The assistant's sound is ready", 30000); await settled();
        await press("Hear the assistant"); await settled(); await press("Talk to the assistant"); await owner.hears(100, 100); };
    await talk(); await press("End call"); await says("#timeline", "Your microphone was heard for", 30000); await settled();
    const result = (await view()).messages.at(-1); assert.equal(result.role, "assistant"); assert.equal((await view()).conversation.closed, false);
    // The result goes into a message to somebody who was not in the call.
    await back(guest); await guest.page.locator("#actor").getByLabel("Organizer", { exact: true }).check(); await guest.says("#notice", "Connected"); await open(guest);
    assert.equal(await guest.page.locator("#timeline li").count(), 0);
    await page.locator("#timeline > li").filter({ hasText: "Your microphone was heard for" }).getByRole("button", { name: "Quote in a message" }).click();
    await audience("#message-contacts", ["Organizer"]); await page.locator("#message").fill("This is what the assistant told me."); await shot("078-quote"); await press("Send message"); await settled();
    await guest.says("#timeline", "This is what the assistant told me."); const read = (await view(guest)).messages; assert.equal(read.length, 1);
    assert.equal(read[0].text, "Assistant (simulated) wrote: “" + result.text + "”\n\nThis is what the assistant told me."); check("a-follow-up-quotes-the-result-with-its-author");
    const refused = await guest.api("prepare", { key: "quote-unseen", action: { type: "message.send", conversationId: cid, recipients: ["owner"], text: "I know.", about: result.id } });
    assert.equal(refused.value.error?.code, "app-citation-unavailable"); check("nobody-can-quote-what-they-cannot-read");
    // One action is saved but not sent, and a call is running, when everything stops at once.
    await talk(); const calling = (await view()).sessions.at(-1).id, before = (await view()).messages.length;
    const saved = await api("prepare", { key: "saved-before-the-stop", action: { type: "message.send", conversationId: cid, recipients: ["assistant"], text: "Written just before the power went out." } });
    assert.equal(saved.status, 200); await app.kill(); await page.goto("about:blank"); await guest.page.goto("about:blank");
    app = await start(...flags); await back(); await open();
    await says("#timeline", "interrupted by a restart", 30000); await says("#assistant-status", "The last call ended", 30000); await shot("078-after-the-stop");
    const after = await view(); assert.equal(after.sessions.find(value => value.id === calling).state, "ended"); assert.equal(after.messages.length, before + 1);
    check("an-interrupted-call-is-ended-and-told-once", { state: after.sessions.at(-1).state });
    await press("Submit saved action"); await says("#timeline", "Written just before the power went out."); await settled();
    const count = async text => (await view()).messages.filter(message => message.text.includes(text)).length;
    assert.equal(await count("before the power went out"), 1); check("a-saved-action-is-sent-once-after-the-restart");
    // The server hangs while a message is on its way, and then everything stops.
    const lost = await api("prepare", { key: "lost-answer", action: { type: "message.send", conversationId: cid, recipients: ["assistant"], text: "The answer to this one is lost." } }), id = lost.value.operation.operationId;
    app.hang(); await api("submit", { operationId: id }); const operation = async () => (await api("state", {})).value.operations.find(value => value.operationId === id);
    assert.equal((await operation()).submission, "uncertain"); await shot("078-hanging-server"); await app.kill(); await page.goto("about:blank");
    app = await start(...flags); await back(); await open(); assert.equal((await operation()).submission, "uncertain"); assert.equal(await count("The answer to this one is lost."), 0);
    await press("Recover original"); await settled(); const found = await operation(); await shot("078-lost-answer"); const arrived = await count("The answer to this one is lost.");
    check("a-lost-answer-is-looked-up-under-its-original-id", { submission: found.submission, state: found.state ?? null, arrived });
    assert.equal(arrived, found.state === "completed" ? 1 : 0);
    // Another restart finds nothing to do: no second notice, call or message.
    const settledView = await view(); await page.goto("about:blank"); await app.stop(); app = await start(...flags); await back(); await open();
    await talk(); await press("End call"); await says("#assistant-status", "The last call ended", 30000); await settled();
    const last = await view(); assert.equal(await count("interrupted by a restart"), 1); assert.equal(last.sessions.length, settledView.sessions.length + 1);
    assert.deepEqual(last.messages.slice(0, settledView.messages.length), settledView.messages); check("a-further-restart-repeats-nothing-and-calls-work");
});
