// Guided stages of the reference app against a real Connect server, the
// installed Node SDK and Chromium with a synthetic microphone. Every other
// person is simulated on this machine. No model, carrier or provider is used.
//
//   node scripts/check-reference-app-stages.mjs --consumer DIR --connect FILE --output DIR
//
// DIR is an ordinary npm project below .local with @rudeless/connect installed.
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { setTimeout as pause } from "node:timers/promises";
import { rehearse } from "./lib/reference_app_rehearsal.mjs";
await rehearse("connect/reference-app-stages/1", async ({ start, person, check }) => {
    let app = await start("--assistant", "simulated"); const { origin } = app; check("one-command-setup");
    const owner = await person("owner"), guest = await person("organizer"), { page, press, says, actor, hears, plays, audience, api, shot, metrics, heardSince } = owner;
    const settledActions = owner.settled;
    await page.goto(origin); await says("#notice", "Connected");
    // G6-074: one conversation with typed messages and a file.
    await audience("#create-contacts", ["Assistant (simulated)"]); await press("Create conversation");
    await says("#conversation-title", /^Conversation$/); await settledActions();
    // G6-075: the organizer becomes a participant, and only then can be written to.
    assert.equal(await page.locator("#message-contacts").getByText("Organizer").count(), 0);
    await press("Add Organizer"); await says("#participants", "Organizer"); await settledActions();
    check("organizer-added-as-participant");
    await audience("#message-contacts", ["Assistant (simulated)"]);
    await page.locator("#message").fill("I missed my flight. Please find a way to the event."); await press("Send message");
    await says("#timeline", "I missed my flight"); await settledActions();
    await audience("#message-contacts", ["Organizer"]);
    await page.locator("#file").setInputFiles({ name: "arrival.txt", mimeType: "text/plain", buffer: Buffer.from("Sandbox arrival plan\n") });
    await press("Send file to this audience"); await says("#timeline", "Shared a file: arrival.txt"); await settledActions();
    const conversationId = (await api("state", {})).value.conversations[0].id;
    const file = (await api("view", { conversationId })).value.messages.find(message => message.files.length).files[0];
    await actor("Organizer"); assert.equal(await page.locator("#timeline li").count(), 1);
    const [download] = await Promise.all([page.waitForEvent("download"), page.locator("#timeline button").click()]);
    assert.equal(download.suggestedFilename(), "arrival.txt"); assert.equal(await readFile(await download.path(), "utf8"), "Sandbox arrival plan\n");
    check("typed-message-and-file-reach-only-their-audience");
    await actor("Assistant (simulated)"); assert.equal(await page.locator("#timeline").getByText("arrival.txt").count(), 0);
    const refused = await api("file", { conversationId, fileId: file.id });
    assert.notEqual(refused.status, 200); check("another-participant-cannot-read-the-file", { code: refused.value.error.code });
    // G6-074: a voice call with an explicit choice of what the assistant may use.
    await actor("Owner"); await page.locator("#assistant-messages input").check(); await shot("074-before-call");
    await press("Call the assistant"); await says("#assistant-status", "The assistant answered", 30000); await settledActions();
    await press("Join with audio"); await says("#assistant-status", "The assistant's sound is ready", 30000); await settledActions();
    await press("Hear the assistant"); await settledActions(); await press("Talk to the assistant");
    await hears(150, 150);
    const during = await metrics(); await shot("074-in-call");
    check("browser-and-assistant-hear-each-other", { sentRtp: during.sentRtp, playedAudioFrames: during.playedAudioFrames });
    await press("End call"); await says("#timeline", "Your microphone was heard for", 30000);
    const view = (await api("view", { conversationId })).value, outcome = view.messages.at(-1).text;
    assert.equal(view.conversation.closed, false); assert.match(outcome, /could use 1 of 1 shared messages/);
    assert.equal(view.messages.at(-1).role, "assistant"); await shot("074-after-call");
    check("attributed-outcome-in-the-same-conversation", { outcome });
    // The assistant takes no video. The page says so and the next call works.
    const calls = () => page.locator("#sessions > li").count(), latest = text => page.locator("#sessions > li").last().filter({ hasText: text }).waitFor();
    const before = await calls();
    await audience("#invite-contacts", ["Assistant (simulated)"]); await page.locator("#medium").selectOption("voice+video"); await press("Invite");
    await page.waitForFunction(count => document.querySelectorAll("#sessions > li").length > count, before);
    await latest("Assistant (simulated): declined"); await says("#assistant-status", "The assistant did not take the last call"); await settledActions();
    await shot("074-declined"); check("a-refused-call-is-shown-and-can-be-followed-by-another");
    // A browser that goes away finds the same call again and says what is off.
    await press("Call the assistant"); await says("#assistant-status", "The assistant answered", 30000); await settledActions();
    await press("Join with audio"); await says("#assistant-status", "The assistant's sound is ready", 30000); await settledActions();
    await press("Hear the assistant"); await settledActions(); await press("Talk to the assistant"); await hears(50, 50);
    const running = (await api("view", { conversationId })).value.sessions.at(-1).id;
    await page.reload(); await says("#notice", "Connected"); await press("Conversation 1");
    await says("#assistant-status", "The assistant's sound is ready", 30000); await says("#media-status", "No media is being shared"); await shot("074-browser-back");
    await press("Talk to the assistant"); await hears(50, 50);
    const same = (await api("view", { conversationId })).value.sessions.at(-1);
    assert.deepEqual([same.id, same.state], [running, "active"]); check("a-reloaded-browser-continues-the-same-call");
    await press("End call"); await says("#assistant-status", "The last call ended", 30000); await settledActions();
    // G6-076: the assistant calls the organizer. The owner follows the call
    // without sound, speaks to the assistant in private and then takes over.
    await press("Ask the assistant to call Organizer");
    await settledActions(); await guest.page.goto(origin); await guest.says("#notice", "Connected");
    await guest.actor("Organizer"); await guest.press("Accept"); await guest.settled();
    await guest.press("Join audio"); await guest.says("#connections", /ready|active/); await guest.settled();
    await guest.press("Listen to Assistant (simulated)"); await guest.settled(); await guest.press("Start microphone");
    await guest.hears(100, 100); await guest.plays(["assistant"]);
    check("organizer-and-assistant-hear-each-other");
    await press("Follow this call"); await settledActions(); const speaking = () => says("#takeover-status", "The assistant is speaking with Organizer", 30000);
    await speaking(); await shot("076-before");
    // The owner may say no, and the call has never stopped.
    let from = Date.now();
    await press("Speak privately with the assistant"); await press("Not now"); await speaking(); await settledActions();
    assert.deepEqual(await guest.heardSince(from), ["assistant"]); check("a-declined-private-talk-changes-nothing");
    /** The organizer is on hold from the moment the page says so. */
    const aside = async () => {
        await press("Speak privately with the assistant"); await press("Join in private");
        await says("#takeover-status", "is on hold and hears neither of you", 30000); await settledActions();
        await press("Use my microphone"); await plays(["assistant"]); const from = await guest.plays([]);
        await pause(1500); assert.deepEqual(await guest.heardSince(from), []); return from;
    };
    from = await aside(); await shot("076-private");
    check("owner-and-assistant-speak-in-private", { ownerHears: await heardSince(from), organizerHears: await guest.heardSince(from) });
    await press("Give the call back to the assistant"); await says("#takeover-status", "The assistant has the call back", 30000); await settledActions();
    await guest.plays(["assistant"]); check("the-assistant-gets-the-call-back-on-the-kept-connection");
    from = await aside();
    await press("Take over, assistant keeps listening"); await says("#notice", "Agree to speak on this call first");
    assert.deepEqual(await guest.heardSince(from), []);
    await page.locator("#takeover-agreed").check(); await press("Take over, assistant keeps listening");
    await says("#takeover-status", "You are now speaking with Organizer", 30000); await settledActions();
    check("the-call-moves-only-after-consent");
    await guest.plays(["owner"]); from = await plays(["organizer"]); await pause(1500); await shot("076-taken-over");
    await guest.shot("076-organizer");
    const now = { ownerHears: await heardSince(from), organizerHears: await guest.heardSince(from) };
    assert.deepEqual(now, { ownerHears: ["organizer"], organizerHears: ["owner"] }); check("owner-and-organizer-hear-only-each-other", now);
    // The app starts again on the same state, now without a voice assistant.
    const known = (await api("view", { conversationId })).value;
    await guest.page.goto("about:blank"); await page.goto("about:blank");
    const first = await app.stop(); assert.equal(first.code, 0); app = await start();
    await page.goto(app.origin); await says("#notice", "Connected"); await press("Conversation 1");
    await says("#assistant-status", "No voice assistant is set up here"); await settledActions();
    const kept = (await api("view", { conversationId })).value;
    assert.deepEqual([kept.conversation, kept.participants, kept.messages], [known.conversation, known.participants, known.messages]);
    check("a-restarted-app-shows-the-same-conversation", { calls: kept.sessions.map(session => session.state) });
    await press("Call the assistant"); await says("#assistant-status", "No voice assistant is set up here, so nobody may answer"); await settledActions();
    await shot("074-no-assistant"); await press("Cancel call"); await says("#assistant-status", "The last call was cancelled", 30000); await settledActions();
    await audience("#message-contacts", ["Assistant (simulated)"]); await page.locator("#message").fill("Please call me back when you can."); await press("Send message");
    await says("#timeline", "Please call me back"); check("without-a-voice-assistant-messages-still-work");
});
