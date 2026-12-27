// Guided stages of the reference app against a real Connect server, the
// installed Node SDK and Chromium with a synthetic microphone. Every other
// person is simulated on this machine. No model, carrier or provider is used.
//
//   node scripts/check-reference-app-stages.mjs --consumer DIR --connect FILE --output DIR
//
// DIR is an ordinary npm project below .local with @rudeless/connect installed.
import assert from "node:assert/strict";
import { spawn, execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { cp, mkdir, readFile, writeFile, mkdtemp } from "node:fs/promises";
import { createRequire } from "node:module";
import { join, resolve } from "node:path";
import { setTimeout as pause } from "node:timers/promises";
import { fileURLToPath } from "node:url";
const root = fileURLToPath(new URL("../", import.meta.url));
const options = Object.fromEntries(process.argv.slice(2).reduce((rows, value, index, all) =>
    index % 2 ? rows : [...rows, [value.replace(/^--/, ""), all[index + 1]]], []));
const consumer = resolve(options.consumer ?? ""), connect = resolve(options.connect ?? ""), output = resolve(options.output ?? "");
for (const path of [consumer, output]) assert.ok(path.startsWith(join(root, ".local") + "/"), "consumer and output belong below .local");
const { chromium } = createRequire(import.meta.url)("playwright");
await mkdir(output, { recursive: true, mode: 0o700 });
const work = await mkdtemp(join(consumer, "stages-"));
for (const name of ["app", "worker", "fixtures", "scenario.mjs", "scenario.json"])
    await cp(join(root, "examples/parley-on-connect", name), join(work, name), { recursive: true });
const sha = async path => createHash("sha256").update(await readFile(path)).digest("hex");
const report = { format: "connect/reference-app-stages/1", passed: false, checks: [], platform: process.platform, architecture: process.arch,
    node: process.version, source_revision: execFileSync("git", ["rev-parse", "HEAD"], { cwd: root, encoding: "utf8" }).trim(),
    source_clean: execFileSync("git", ["status", "--porcelain"], { cwd: root, encoding: "utf8" }).trim() === "",
    binary_sha256: await sha(connect), task_complete: false,
    scope: "Local rehearsal with simulated people. It qualifies no provider, carrier, remote host or matrix configuration." };
let stage = "start";
const check = (name, facts) => { stage = name; report.checks.push({ name, ...(facts ? { facts } : {}) }); process.stdout.write(JSON.stringify({ check: name, ...(facts ?? {}) }) + "\n"); };
let diagnostics = "";
/** The app as one command starts it. The same state directory survives a restart. */
async function start(...flags) {
    const child = spawn(process.execPath, [join(work, "app/run.mjs"), "--state", join(work, ".local/parley"), "--connect", connect, ...flags],
        { cwd: work, env: Object.fromEntries(["PATH", "HOME", "LANG"].filter(key => process.env[key]).map(key => [key, process.env[key]])), stdio: ["ignore", "pipe", "pipe"] });
    const finished = new Promise(done => child.once("close", (code, signal) => done({ code, signal })));
    child.stderr.on("data", bytes => { diagnostics = (diagnostics + bytes).slice(-16384); });
    const origin = await new Promise((done, reject) => {
        let text = ""; child.stdout.on("data", bytes => { text += bytes; const match = /http:\/\/127\.0\.0\.1:\d+/.exec(text); if (match) done(match[0]); });
        void finished.then(() => reject(Error("The app stopped during setup")));
    });
    return { origin, stop: () => { child.kill("SIGINT"); return finished; } };
}
/** Everybody has a tone of their own, so what a page plays says whom it lets in. */
const TONES = { owner: 300, assistant: 500, organizer: 900 };
function listenIn([tones, own]) {
    if (!navigator.mediaDevices) return; // An empty page.
    navigator.mediaDevices.getUserMedia = async () => {
        const context = new AudioContext({ sampleRate: 48000 }), tone = context.createOscillator(), level = context.createGain(), out = context.createMediaStreamDestination();
        tone.frequency.value = tones[own]; level.gain.value = 0.08; tone.connect(level).connect(out); tone.start(); return out.stream;
    };
    const taps = new Map(), connect = AudioNode.prototype.connect, heard = window.__heard = [];
    AudioNode.prototype.connect = function (target, ...rest) {
        if (this instanceof AudioBufferSourceNode && target === this.context.destination) {
            if (!taps.has(this.context)) { const tap = this.context.createAnalyser(); tap.fftSize = 4096; tap.smoothingTimeConstant = 0; taps.set(this.context, tap); }
            connect.call(this, taps.get(this.context));
        }
        return connect.call(this, target, ...rest);
    };
    setInterval(() => {
        const names = new Set(), levels = {};
        for (const [context, tap] of taps) {
            const bins = new Float32Array(tap.frequencyBinCount); if (context.state !== "running") continue; tap.getFloatFrequencyData(bins);
            for (const [name, hz] of Object.entries(tones)) {
                levels[name] = Math.round(bins[Math.round(hz * tap.fftSize / context.sampleRate)]); if (levels[name] > -46) names.add(name);
            }
        }
        // All tones are near -30 dB. A gap between two packets spreads less than -50 dB elsewhere.
        heard.push({ at: Date.now(), names: [...names].sort(), levels }); if (heard.length > 6000) heard.shift();
    }, 50);
}
let app, browser, page, guest;
try {
    app = await start("--assistant", "simulated"); const { origin } = app; check("one-command-setup");
    browser = await chromium.launch({ args: ["--use-fake-ui-for-media-stream", "--use-fake-device-for-media-stream", "--autoplay-policy=no-user-gesture-required"] });
    const context = await browser.newContext({ viewport: { width: 1280, height: 1400 }, deviceScaleFactor: 2, permissions: ["microphone"] });
    page = await context.newPage(); page.setDefaultTimeout(20000); await page.addInitScript(listenIn, [TONES, "owner"]);
    const failures = []; page.on("pageerror", error => failures.push(error.message));
    // The organizer stays in the call in a browser of their own.
    guest = await (await browser.newContext({ viewport: { width: 1280, height: 1400 }, deviceScaleFactor: 2, permissions: ["microphone"] })).newPage();
    guest.setDefaultTimeout(20000); await guest.addInitScript(listenIn, [TONES, "organizer"]); guest.on("pageerror", error => failures.push("organizer: " + error.message));
    const press = (name, on = page) => on.getByRole("button", { name, exact: true }).click();
    const says = (id, text, timeout, on = page) => on.locator(id).filter({ hasText: text }).first().waitFor({ timeout });
    const actor = async (label, on = page) => {
        await on.locator("#actor").getByLabel(label, { exact: true }).check(); await says("#notice", "Connected", undefined, on);
        await press("Conversation 1", on); await says("#conversation-title", /^Conversation$/, undefined, on);
    };
    const hears = (sent, played, on = page) => on.waitForFunction(([sent, played]) => {
        const m = JSON.parse(document.querySelector("#media-status").dataset.metrics ?? "{}");
        return m.sentRtp > sent && m.playedAudioFrames > played; }, [sent, played], { timeout: 40000 });
    const audience = async (list, labels) => { for (const input of await page.locator(list + " label").all())
        await input.locator("input").setChecked(labels.includes((await input.textContent()).trim())); };
    /** Wait until a page plays exactly these people for a while, then keep watching. */
    const plays = async (on, names, ms = 1500) => { await on.waitForFunction(([names, ms]) => {
        const last = window.__heard.filter(entry => entry.at > Date.now() - ms);
        return last.length > ms / 100 && names.every(name => last.filter(entry => entry.names.includes(name)).length > last.length * 0.8) &&
            last.every(entry => entry.names.every(name => names.includes(name))); }, [[...names].sort(), ms], { timeout: 20000 }); return Date.now(); };
    const heardSince = async (on, from) => (await on.evaluate(from => [...new Set(window.__heard.filter(entry => entry.at >= from).flatMap(entry => entry.names))], from)).sort();
    const settledActions = (on = page) => on.waitForFunction(() => !document.querySelector("#pending").children.length &&
        !document.querySelector("#create-form button").disabled);
    const api = (path, body) => page.evaluate(async ([path, body]) => { const response = await fetch("/api/" + path, { method: "POST",
        headers: { "Content-Type": "application/json", "X-Parley-Request": "1" }, body: JSON.stringify(body) });
        return { status: response.status, value: await response.json() }; }, [path, body]);
    const shot = name => page.screenshot({ path: join(output, name + ".png"), fullPage: true });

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
    const metrics = (on = page) => on.locator("#media-status").evaluate(value => JSON.parse(value.dataset.metrics ?? "{}"));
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
    await settledActions(); await guest.goto(origin); await says("#notice", "Connected", undefined, guest);
    await actor("Organizer", guest); await press("Accept", guest); await settledActions(guest);
    await press("Join audio", guest); await says("#connections", /ready|active/, undefined, guest); await settledActions(guest);
    await press("Listen to Assistant (simulated)", guest); await settledActions(guest); await press("Start microphone", guest);
    await hears(100, 100, guest); await plays(guest, ["assistant"]);
    check("organizer-and-assistant-hear-each-other");
    await press("Follow this call"); await settledActions(); const speaking = () => says("#takeover-status", "The assistant is speaking with Organizer", 30000);
    await speaking(); await shot("076-before");
    // The owner may say no, and the call has never stopped.
    let from = Date.now();
    await press("Speak privately with the assistant"); await press("Not now"); await speaking(); await settledActions();
    assert.deepEqual(await heardSince(guest, from), ["assistant"]); check("a-declined-private-talk-changes-nothing");
    /** The organizer is on hold from the moment the page says so. */
    const aside = async () => {
        await press("Speak privately with the assistant"); await press("Join in private");
        await says("#takeover-status", "is on hold and hears neither of you", 30000); await settledActions();
        await press("Use my microphone"); await plays(page, ["assistant"]); const from = await plays(guest, []);
        await pause(1500); assert.deepEqual(await heardSince(guest, from), []); return from;
    };
    from = await aside(); await shot("076-private");
    check("owner-and-assistant-speak-in-private", { ownerHears: await heardSince(page, from), organizerHears: await heardSince(guest, from) });
    await press("Give the call back to the assistant"); await says("#takeover-status", "The assistant has the call back", 30000); await settledActions();
    await plays(guest, ["assistant"]); check("the-assistant-gets-the-call-back-on-the-kept-connection");
    from = await aside();
    await press("Take over, assistant keeps listening"); await says("#notice", "Agree to speak on this call first");
    assert.deepEqual(await heardSince(guest, from), []);
    await page.locator("#takeover-agreed").check(); await press("Take over, assistant keeps listening");
    await says("#takeover-status", "You are now speaking with Organizer", 30000); await settledActions();
    check("the-call-moves-only-after-consent");
    await plays(guest, ["owner"]); from = await plays(page, ["organizer"]); await pause(1500); await shot("076-taken-over");
    await guest.screenshot({ path: join(output, "076-organizer.png"), fullPage: true });
    const now = { ownerHears: await heardSince(page, from), organizerHears: await heardSince(guest, from) };
    assert.deepEqual(now, { ownerHears: ["organizer"], organizerHears: ["owner"] }); check("owner-and-organizer-hear-only-each-other", now);
    // The app starts again on the same state, now without a voice assistant.
    const known = (await api("view", { conversationId })).value;
    await guest.goto("about:blank"); await page.goto("about:blank");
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
    assert.deepEqual(failures, []); report.passed = true;
} catch (error) {
    report.failure = { stage, message: String(error?.message ?? error).slice(0, 2000) }; process.exitCode = 1;
    for (const [name, on] of Object.entries({ owner: page, organizer: guest })) if (on) {
        const heard = await on.evaluate(() => window.__heard?.slice(-40).map(entry => Object.values(entry.levels).join("/"))).catch(() => null);
        report.heard = { ...report.heard, [name]: heard };
    }
    if (page) { report.media = await page.locator("#media-status").evaluate(value => ({ text: value.textContent, metrics: value.dataset.metrics })).catch(() => null);
        report.notice = await page.locator("#notice").textContent().catch(() => null); await page.screenshot({ path: join(output, "failure.png"), fullPage: true }).catch(() => {}); }
    process.stderr.write(JSON.stringify(report.failure) + "\n");
} finally {
    await browser?.close(); report.stopped = await app?.stop() ?? null; report.app_diagnostics = diagnostics;
    if (report.stopped?.code !== 0) { report.passed = false; process.exitCode = 1; }
    report.state = work.slice(root.length); await writeFile(join(output, "report.json"), JSON.stringify(report, null, 2) + "\n");
    process.stdout.write(JSON.stringify({ passed: report.passed, report: join(output, "report.json").slice(root.length) }) + "\n");
}
