// What the rehearsals of the reference app share: an isolated copy of the app in
// an ordinary npm project, its one start command, one browser page per person,
// and a report. No model, carrier or provider is used.
import assert from "node:assert/strict";
import { spawn, execFileSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { cp, mkdir, readdir, readFile, stat, writeFile, mkdtemp } from "node:fs/promises";
import { createRequire } from "node:module";
import { join, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
const root = fileURLToPath(new URL("../../", import.meta.url));
/** Everybody has a tone of their own, so what a page plays says whom it lets in. */
const TONES = { owner: 300, assistant: 500, booker: 700, organizer: 900 };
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
/** The controls of one page, as its person uses them. */
function controls(page, output) {
    const says = (id, text, timeout) => page.locator(id).filter({ hasText: text }).first().waitFor({ timeout });
    const press = name => page.getByRole("button", { name, exact: true }).click();
    return { page, says, press,
        actor: async label => {
            await page.locator("#actor").getByLabel(label, { exact: true }).check(); await says("#notice", "Connected");
            await press("Conversation 1"); await says("#conversation-title", /^Conversation$/);
        },
        audience: async (list, labels) => { for (const input of await page.locator(list + " label").all())
            await input.locator("input").setChecked(labels.includes((await input.textContent()).trim())); },
        settled: () => page.waitForFunction(() => !document.querySelector("#pending").children.length && !document.querySelector("#create-form button").disabled),
        api: (path, body) => page.evaluate(async ([path, body]) => { const response = await fetch("/api/" + path, { method: "POST",
            headers: { "Content-Type": "application/json", "X-Parley-Request": "1" }, body: JSON.stringify(body) });
            return { status: response.status, value: await response.json() }; }, [path, body]),
        shot: name => page.screenshot({ path: join(output, name + ".png"), fullPage: true }),
        metrics: () => page.locator("#media-status").evaluate(value => JSON.parse(value.dataset.metrics ?? "{}")),
        hears: (sent, played) => page.waitForFunction(([sent, played]) => {
            const m = JSON.parse(document.querySelector("#media-status").dataset.metrics ?? "{}");
            return m.sentRtp > sent && m.playedAudioFrames > played; }, [sent, played], { timeout: 40000 }),
        /** Wait until the page plays exactly these people for a while, then keep watching. */
        plays: async (names, ms = 1500) => { await page.waitForFunction(([names, ms]) => {
            const last = window.__heard.filter(entry => entry.at > Date.now() - ms);
            return last.length > ms / 100 && names.every(name => last.filter(entry => entry.names.includes(name)).length > last.length * 0.8) &&
                last.every(entry => entry.names.every(name => names.includes(name))); }, [[...names].sort(), ms], { timeout: 20000 }); return Date.now(); },
        heardSince: async from => (await page.evaluate(from => [...new Set(window.__heard.filter(entry => entry.at >= from).flatMap(entry => entry.names))], from)).sort(),
        /** The longest time since `from` in which this page did not play a voice. */
        without: (name, from) => page.evaluate(([name, from]) => [...window.__heard.filter(entry => entry.at >= from && entry.names.includes(name)).map(entry => entry.at), Date.now()]
            .reduce(({ gap, last }, at) => ({ gap: Math.max(gap, at - last), last: at }), { gap: 0, last: from }).gap, [name, from]) };
}
/** Run `story` and write its report. A failure keeps the page and what was heard. */
export async function rehearse(format, story) {
    const options = Object.fromEntries(process.argv.slice(2).reduce((rows, value, index, all) =>
        index % 2 ? rows : [...rows, [value.replace(/^--/, ""), all[index + 1]]], []));
    const consumer = resolve(options.consumer ?? ""), connect = resolve(options.connect ?? ""), output = resolve(options.output ?? "");
    for (const path of [consumer, output]) assert.ok(path.startsWith(join(root, ".local") + "/"), "consumer and output belong below .local");
    const { chromium } = createRequire(import.meta.url)("playwright");
    await mkdir(output, { recursive: true, mode: 0o700 });
    const work = await mkdtemp(join(consumer, "stages-"));
    for (const name of ["app", "worker", "fixtures", "scenario.mjs", "scenario.json"])
        await cp(join(root, "examples/parley-on-connect", name), join(work, name), { recursive: true });
    const git = (...argv) => execFileSync("git", argv, { cwd: root, encoding: "utf8" }).trim();
    const report = { format, passed: false, checks: [], platform: process.platform, architecture: process.arch, node: process.version,
        source_revision: git("rev-parse", "HEAD"), source_clean: git("status", "--porcelain") === "",
        binary_sha256: createHash("sha256").update(await readFile(connect)).digest("hex"), task_complete: false,
        scope: "Local rehearsal with simulated people. It qualifies no provider, carrier, remote host or matrix configuration." };
    let stage = "start", diagnostics = "", browser; const pages = {}, failures = [], stopped = [], apps = new Set();
    // Every failure line the app wrote, with the moment it arrived, so that a scene can say which ones it expects.
    const appLines = []; let unread = "";
    // Values handed to the app that nothing may print: each stream is looked at as it arrives, across its pieces.
    const secrets = new Map(), printedSecrets = new Set();
    const guarded = () => { let tail = ""; return bytes => { const text = tail + bytes; tail = text.slice(-512);
        for (const [name, value] of secrets) if (text.includes(value)) printedSecrets.add(name); }; };
    const reads = bytes => {
        diagnostics = (diagnostics + bytes).slice(-16384); unread += bytes;
        for (let end; (end = unread.indexOf("\n")) >= 0; unread = unread.slice(end + 1)) {
            const line = unread.slice(0, end); if (!line.startsWith("PARLEY_APP_FAILURE ")) continue;
            let said; try { said = JSON.parse(line.slice(19)); } catch { said = { unreadable: line.slice(0, 200) }; }
            appLines.push({ at: Date.now(), stage, said });
        }
    };
    const check = (name, facts) => { stage = name; report.checks.push({ name, ...(facts ? { facts } : {}) }); process.stdout.write(JSON.stringify({ check: name, ...(facts ?? {}) }) + "\n"); };
    /** The app as one command starts it. The same state directory survives a restart. */
    const start = (...flags) => startWith({}, ...flags);
    /** The same, with named variables of this process handed to the app's command, for a key that only the server reads. */
    async function startWith(environment, ...flags) {
        const child = spawn(process.execPath, [join(work, "app/run.mjs"), "--state", join(work, ".local/parley"), "--connect", connect, "--server-log", "bounded", ...flags],
            { cwd: work, env: { ...Object.fromEntries(["PATH", "HOME", "LANG"].filter(key => process.env[key]).map(key => [key, process.env[key]])), ...environment }, detached: true, stdio: ["ignore", "pipe", "pipe"] });
        const finished = new Promise(done => child.once("close", (code, signal) => done({ code, signal })));
        for (const [name, value] of Object.entries(environment)) if (typeof value === "string" && value.length >= 24 && !value.startsWith("/")) secrets.set(name, value);
        child.stderr.on("data", guarded()); child.stdout.on("data", guarded());
        child.stderr.on("data", reads);
        const printed = await new Promise((done, reject) => {
            let text = ""; child.stdout.on("data", bytes => { text += bytes; if (/ app: http:\S+\n/.test(text)) done(text); });
            void finished.then(() => reject(Object.assign(Error("The app stopped during setup"), { setup: /PARLEY_SETUP_FAILURE (\{[^\n]+\})/.exec(diagnostics)?.[1] })));
        });
        const address = name => new RegExp(name + ": (http://127\\.0\\.0\\.1:\\d+)").exec(printed)?.[1];
        const app = { state: join(work, ".local/parley"), printedSecrets: () => [...printedSecrets].sort(), origin: address("app"), phones: address("phones"), provider: /not a live assistant: (http:\/\/127\.0\.0\.1:\d+)/.exec(printed)?.[1],
            stop: () => { apps.delete(app); child.kill("SIGINT"); return finished.then(result => { stopped.push(result); return result; }); } };
        /** As a power cut does it: the app, its server and its phones at once. */
        app.kill = () => { apps.delete(app); process.kill(-child.pid, "SIGKILL"); return finished; };
        /** The server stops answering, as one does whose machine hangs. */
        app.hang = () => process.kill(Number(execFileSync("pgrep", ["-g", String(child.pid), "-f", " serve --config "], { encoding: "utf8" }).trim().split("\n").at(-1)), "SIGSTOP");
        /** Ask Connect itself, with the own credential of one person of the app. */
        const asks = async (actor, question) => {
            const { NodeClient } = await import(pathToFileURL(join(consumer, "node_modules/@rudeless/connect/dist/index.js")));
            const state = join(work, ".local/parley"), config = JSON.parse(await readFile(join(state, "app.json"), "utf8")).actors[actor].config;
            const client = new NodeClient({ config: join(state, config), executable: join(state, "runtime/connect") });
            const read = async (cid, type, payload) => (await client.raw.read({ v: 2, id: "rehearsal_" + randomUUID(), ts: new Date().toISOString(), type, payload, cid }, { timeoutMs: 5000 })).map(frame => frame.value);
            try { return await question(read); } finally { await client.close({ timeoutMs: 5000 }); }
        };
        /** Every current record of a conversation that this person may see. */
        app.shows = (actor, cid) => asks(actor, async read => {
            for (let items = [], page; ;) {
                const snapshot = (await read(cid, "conversation.get", page ? { page } : {})).find(frame => frame.type === "conversation.snapshot").payload;
                items.push(...snapshot.items); if (!snapshot.has_more) return items; page = snapshot.next_page;
            }
        });
        /** Connect's own record of one operation, for the person who asked for it. */
        app.operation = (actor, cid, operationId) => asks(actor, async read =>
            (await read(cid, "operation.get", { operation_id: operationId })).find(frame => frame.type === "operation.updated").payload);
        apps.add(app); return app;
    }
    /** A browser of their own for one person, with that person's tone. */
    async function person(name) {
        const context = await browser.newContext({ viewport: { width: 1280, height: 1400 }, deviceScaleFactor: 2, permissions: ["microphone"] });
        const page = pages[name] = await context.newPage(); page.setDefaultTimeout(20000);
        await page.addInitScript(listenIn, [TONES, name]); page.on("pageerror", error => failures.push(name + ": " + error.message));
        return controls(page, output);
    }
    try {
        browser = await chromium.launch({ args: ["--use-fake-ui-for-media-stream", "--use-fake-device-for-media-stream", "--autoplay-policy=no-user-gesture-required"] });
        await story({ start, startWith, options, person, check, appLines: () => appLines.map(line => ({ ...line })) });
        assert.deepEqual(failures, []); report.passed = true;
    } catch (error) {
        report.failure = { stage, message: String(error?.message ?? error).slice(0, 2000) };
        for (const [name, page] of Object.entries(pages)) {
            const seen = await page.evaluate(() => { const media = document.querySelector("#media-status");
                return { heard: window.__heard?.slice(-40).map(entry => Object.values(entry.levels).join("/")), media: media?.textContent, metrics: media?.dataset.metrics,
                    notice: document.querySelector("#notice")?.textContent }; }).catch(() => null);
            report.pages = { ...report.pages, [name]: seen }; await page.screenshot({ path: join(output, "failure-" + name + ".png"), fullPage: true }).catch(() => {});
        }
        process.stderr.write(JSON.stringify(report.failure) + "\n");
    } finally {
        await browser?.close(); for (const app of [...apps]) await app.stop();
        // Written by this run alone, below .local: what Connect did, for a failure that nobody can repeat at will.
        const logs = join(work, ".local/parley/logs"), names = (await readdir(logs).catch(() => [])).filter(name => name.endsWith("-server.log"));
        // The app stops a server whose log reaches 32 MiB, so a report shows how near a run came.
        report.server_logs = [];
        for (const name of names) { await cp(join(logs, name), join(output, name)); report.server_logs.push({ name, bytes: (await stat(join(output, name))).size }); }
        report.stopped = stopped; report.app_diagnostics = diagnostics; report.app_lines = appLines;
        // That run is not a pass. Read the log before it is repeated: something may write without end.
        if (diagnostics.includes('"code":"app-log-capacity"')) { report.log_limit = "log limit reached: read the log before this is run again"; report.passed = false; process.stderr.write(report.log_limit + "\n"); }
        if (stopped.some(result => result.code !== 0)) report.passed = false;
        if (!report.passed) process.exitCode = 1;
        report.state = work.slice(root.length); await writeFile(join(output, "report.json"), JSON.stringify(report, null, 2) + "\n");
        process.stdout.write(JSON.stringify({ passed: report.passed, report: join(output, "report.json").slice(root.length) }) + "\n");
    }
}
