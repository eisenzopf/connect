// The first stage of the reference app with an assistant that Connect hosts at a
// voice provider (G6-074, "configured live mode"): typed messages and a file, a
// voice call from the browser with a choice of what the assistant may use, and
// what was said in the same conversation.
//
//   CONNECT_SECRET_REFERENCES=/absolute/secret-references.toml \
//   node scripts/check-reference-app-live-assistant.mjs --provider vapi --vapi-assistant ID \
//        --consumer DIR --connect FILE --output DIR
//
// `--provider vapi` makes BILLED calls with the key that the references file names
// as VAPI_PRIVATE_KEY. It needs the account owner's word and a written limit first.
// Without that key the run fails; nothing simulated takes the assistant's place.
// `--provider loopback` uses a stand-in on this computer instead. It proves the
// wiring only and its report says so: it never qualifies the live mode.
import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { readdir, readFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { setTimeout as pause } from "node:timers/promises";
import { rehearse } from "./lib/reference_app_rehearsal.mjs";

await rehearse("connect/reference-app-live-assistant/1", async ({ start, startWith, options, person, check }) => {
    const provider = options.provider, live = provider === "vapi";
    assert.ok(["vapi", "loopback"].includes(provider), "--provider vapi or --provider loopback; there is no default");
    const flags = live ? ["--assistant", "vapi", "--vapi-assistant", options["vapi-assistant"] ?? assert.fail("--vapi-assistant with the provider's assistant"),
        ...(options["vapi-socket"] ? ["--vapi-socket", options["vapi-socket"]] : []), ...(options["vapi-model"] ? ["--vapi-model", options["vapi-model"]] : [])] : ["--assistant", "vapi-loopback"];

    // Without the key nothing starts: no server, no page, no other assistant.
    const refused = await startWith({}, "--assistant", "vapi", "--vapi-assistant", "00000000-0000-4000-8000-000000000000").then(() => null, error => error);
    assert.equal(JSON.parse(refused?.setup ?? "{}").code, "app-live-assistant-key", "a run without the key must stop for that reason");
    check("without-the-key-nothing-starts", { stage: JSON.parse(refused.setup).stage });

    // The stand-in's key is made here for this run and handed over like the provider's: by a variable.
    const standInKey = randomBytes(33).toString("base64url");
    let environment = { PARLEY_LOOPBACK_PROVIDER_KEY: standInKey }, keyName = "PARLEY_LOOPBACK_PROVIDER_KEY";
    if (live) {
        // Only the names leave this process: the file's path and the one variable it names.
        const references = process.env.CONNECT_SECRET_REFERENCES; assert.ok(references, "CONNECT_SECRET_REFERENCES names the installation's secret references");
        const variable = /^\[references\.VAPI_PRIVATE_KEY\][^[]*?^variable\s*=\s*["']([A-Z][A-Z0-9_]*)["']/ms.exec(await readFile(references, "utf8"))?.[1];
        environment = { CONNECT_SECRET_REFERENCES: references, ...(variable && process.env[variable] ? { [variable]: process.env[variable] } : {}) }; keyName = variable;
    }
    const began = Date.now(), app = await startWith(environment, ...flags), { origin } = app; check("one-command-setup", { provider });
    const owner = await person("owner"), { page, press, says, hears, audience, api, shot, metrics } = owner;
    await page.goto(origin); await says("#notice", "Connected");
    // The conversation that the setup made and the server's settings name for the hosted assistant.
    await page.locator("#conversations button").first().click(); await says("#conversation-title", /Conversation/); await owner.settled();
    // The assistant is named for what answers. Nothing on the page calls it simulated.
    const named = live ? "Assistant (live, Vapi)" : "Assistant (loopback provider)";
    await page.locator("#message-contacts label").filter({ hasText: named }).waitFor(); await audience("#message-contacts", [named]);
    assert.doesNotMatch(await page.locator("body").innerText(), /Assistant \(simulated\)|Local synthetic participants\. Outcomes/);
    await page.locator("#message").fill("I missed my flight. Please find a way to the event."); await press("Send message");
    await says("#timeline", "I missed my flight"); await owner.settled();
    // The typed answer comes from the provider through Connect, as the same assistant.
    if (!live) await says("#timeline", "Loopback provider, not a live assistant. I read 51 characters.", 30000);
    check("the-assistant-is-named-for-what-answers-and-answers-a-typed-message", { named });
    await page.locator("#file").setInputFiles({ name: "arrival.txt", mimeType: "text/plain", buffer: Buffer.from("Sandbox arrival plan\n") });
    await press("Send file to this audience"); await says("#timeline", "Shared a file: arrival.txt"); await owner.settled();
    const conversationId = (await api("state", {})).value.conversations[0].id;
    check("typed-message-and-file-in-the-conversation");

    // The voice call, with the owner's choice of what the assistant may use.
    for (const box of await page.locator("#assistant-messages input").all()) await box.check();
    await shot("074-live-before-call");
    const called = Date.now(); await press("Call the assistant"); await says("#assistant-status", "The assistant answered", 60000); await owner.settled();
    await press("Join with audio");
    await says("#assistant-status", "The assistant's sound is ready", 60000).catch(async error => {
        // What Connect shows of the assistant's line, and what the stand-in saw, for a hosted call that did not start.
        const lines = (await app.shows("owner", conversationId)).filter(record => record.kind === "connection").map(record => record.data.connection_id.slice(0, 12) + ":" + record.data.state);
        assert.fail(`${error.message.split("\n")[0]}; connections ${lines.join(", ")}; ` + (live ? "" : "stand-in " + JSON.stringify(await (await fetch(app.provider + "/state")).json())));
    });
    await owner.settled();
    await press("Hear the assistant"); await owner.settled(); await press("Talk to the assistant");
    await hears(150, 150); await pause(live ? 15000 : 3000);
    const during = await metrics(); await shot("074-live-in-call");
    check("browser-and-hosted-assistant-hear-each-other", { sentRtp: during.sentRtp, playedAudioFrames: during.playedAudioFrames });
    await press("End call"); await owner.settled(); const callMs = Date.now() - called;

    // What Connect kept of the call, read with the owner's own credential.
    const records = await app.shows("owner", conversationId), kinds = {};
    for (const record of records) kinds[record.kind] = (kinds[record.kind] ?? 0) + 1;
    const view = (await api("view", { conversationId })).value; assert.equal(view.conversation.closed, false);
    const session = records.find(record => record.kind === "session"); assert.ok(session, "the call is a Session of the same conversation");
    await shot("074-live-after-call");
    check("the-call-is-kept-in-the-same-conversation", { kinds, callSeconds: Math.round(callMs / 1000), runSeconds: Math.round((Date.now() - began) / 1000) });
    if (!live) {
        const facts = await (await fetch(app.provider + "/state")).json();
        assert.ok(facts.calls === 1 && facts.sockets === 1 && facts.heardFrames > 50 && facts.contexts >= 1 && facts.refused === 0 && facts.chats === 1, "the stand-in was called once, heard the owner and got the chosen messages: " + JSON.stringify(facts));
        check("LOOPBACK-stand-in-not-a-live-assistant", facts);
    }

    // The key's value is in no file that the run made and in nothing the app printed. Only its name is told here.
    const value = environment[keyName];
    if (value) {
        const holds = [];
        for (const directory of [app.state, resolve(options.output)]) for (const entry of await readdir(directory, { recursive: true, withFileTypes: true })) {
            if (!entry.isFile()) continue; const file = join(entry.parentPath, entry.name);
            if ((await readFile(file)).includes(value)) holds.push(file.slice(directory.length));
        }
        assert.deepEqual({ files: holds, printed: app.printedSecrets() }, { files: [], printed: [] }, "the key's value was written or printed");
        check("the-keys-value-is-in-no-file-and-no-output", { key: keyName, looked_in: ["the app's state directory", "this report's directory", "all the app printed"] });
    } else check("the-keys-value-never-reached-this-run", { storage: "keychain" });
});
