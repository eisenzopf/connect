// The other side of a phone line, simulated on this machine: texts and calls that
// Connect sends arrive here, and one local page answers them. It also stands in
// for the operator's consent records. No carrier and no real number is involved.
import http from "node:http";
import { randomBytes, randomUUID } from "node:crypto";
import { isAbsolute, join } from "node:path";
import { mkdir } from "node:fs/promises";
import { SmsFixture, fixtureBearer, fixturePublicKey } from "./sms.mjs";
import { SipFixture } from "./sip.mjs";

/** Reserved example numbers. The first one is the operator's own. */
export const numbers = Object.freeze({ operator: "+12025550100", owner: "+12025550101", organizer: "+12025550102", booker: "+12025550103" });
const page = `<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width"><title>Simulated phones</title>
<style>body{font:16px/1.5 system-ui;margin:2rem auto;max-width:46rem;padding:0 1rem;color:#1d2b22}section{border:1px solid #cfdccf;border-radius:8px;padding:1rem;margin:1rem 0}button{font:inherit;margin:.25rem .25rem .25rem 0}li{margin:.4rem 0}</style>
<h1>Simulated phones</h1><p>Everything here stays on this computer. No text or call leaves it.</p><p id="notice" role="status"></p><div id="phones"></div>
<script type="module">
const act = async body => { const answer = await fetch("/act", { method: "POST", headers: { "Content-Type": "application/json", "X-Parley-Request": "1" }, body: JSON.stringify(body) });
  document.querySelector("#notice").textContent = answer.ok ? "" : "That is not possible now."; await draw(); };
const node = (name, text) => { const value = document.createElement(name); if (text) value.textContent = text; return value; };
const button = (text, body) => { const value = node("button", text); value.onclick = () => act(typeof body === "function" ? body() : body); return value; };
async function draw() {
  const state = await (await fetch("/state")).json();
  for (const phone of state.phones) {
    let box = document.getElementById(phone.name);
    if (!box) { box = node("section"); box.id = phone.name; box.append(node("h2", phone.label + " " + phone.number), node("ul"), node("div")); const input = node("input"); input.setAttribute("aria-label", "Text from " + phone.label);
      box.append(input, button("Send text", () => ({ phone: phone.name, action: "text", text: input.value }))); document.querySelector("#phones").append(box); }
    const signature = JSON.stringify(phone); if (box.dataset.signature === signature) continue; box.dataset.signature = signature;
    box.querySelector("ul").replaceChildren(...phone.texts.map(text => { const row = node("li", "Text: " + text.text + " (" + text.state + ") "); if (text.state === "accepted") row.append(button("Mark delivered", { phone: phone.name, action: "delivered", id: text.id }), button("Mark failed", { phone: phone.name, action: "delivery-failed", id: text.id })); return row; }));
    const call = phone.call, line = box.querySelector("div"); line.replaceChildren(node("p", call ? (call.state === "ringing" ? "The phone rings." : "In a call.") : phone.reachable ? "No call." : "The phone is off. A call to it gets no answer at all."));
    if (!call) line.append(phone.reachable ? button("Switch the phone off", { phone: phone.name, action: "switch-off" }) : button("Switch the phone on", { phone: phone.name, action: "switch-on" }));
    if (call?.state === "ringing") line.append(button("Answer", { phone: phone.name, action: "answer" }), button("Decline", { phone: phone.name, action: "hang-up" }));
    if (call?.state === "answered") line.append(button("Press 1", { phone: phone.name, action: "key", key: "1" }), button("Press 9", { phone: phone.name, action: "key", key: "9" }), button("Hang up", { phone: phone.name, action: "hang-up" }));
  }
}
new EventSource("/changes").onmessage = draw; await draw();
</script></html>`;

export class ContactDesk {
    #sms; #phones = new Map(); #server; #token = randomBytes(32).toString("hex"); #consents = { revision: 1, grants: [] }; #callbacks = null;
    #delivered = new Map(); #listeners = new Set(); #last = null; #closing;
    /** `people` maps a contact's name to its label and the tone of its phone. */
    static async start({ stateDirectory, people, tones }) {
        if (!isAbsolute(stateDirectory)) throw Error("explicit absolute isolated state directory required");
        await mkdir(stateDirectory, { recursive: true, mode: 0o700 });
        const desk = new ContactDesk();
        const onChange = () => desk.#changed();
        desk.#sms = await new SmsFixture({ ledger: join(stateDirectory, "sms-ledger.json"), onChange }).start();
        for (const [name, person] of Object.entries(people)) desk.#phones.set(name, { ...person, number: numbers[name],
            sip: await new SipFixture({ user: numbers[name], markerHz: person.markerHz, autoAnswer: false, listenFor: tones, onChange }).start() });
        desk.#server = http.createServer((request, response) => void desk.#answer(request, response).catch(() => { if (!response.headersSent) response.writeHead(500); response.end(); }));
        await new Promise((done, reject) => { desk.#server.once("error", reject); desk.#server.listen(0, "127.0.0.1", done); });
        return desk;
    }
    get origin() { return "http://127.0.0.1:" + this.#server.address().port; }
    sipAuthority(name) { return "127.0.0.1:" + this.#phones.get(name).sip.port; }
    get verificationKey() { return fixturePublicKey; }
    /** For the server's own environment only, never for a page or a person. */
    get serverEnvironment() {
        return { CONNECT_TELNYX_API_BASE_URL: this.#sms.url.replace(/v2$/, ""), PARLEY_SMS_KEY: fixtureBearer,
            CONNECT_SMS_AUTHORITY_URL: this.origin + "/grants", CONNECT_SMS_AUTHORITY_TOKEN: this.#token };
    }
    #changed() { for (const listener of this.#listeners) listener.write("data: 1\n\n"); }
    /** Who agreed to receive texts, in which conversation. */
    consent(entries, callbacks) {
        const now = Math.floor(Date.now() / 1000); this.#callbacks = callbacks;
        this.#consents = { revision: Date.now(), grants: entries.map(({ name, conversationId }) => ({ id: "consent-" + randomUUID(), phone: numbers[name], sender: numbers.operator,
            conversation_id: conversationId, purpose: "Simulated travel coordination", consent_id: "simulated-form", disclosure_version: "simulated-1",
            disclosure_text: "Simulated consent on this computer", submitted_at: now - 120, approved_at: now - 60, expires_at: now + 86400 })) };
    }
    state() {
        return { simulated: true, phones: [...this.#phones].map(([name, phone]) => {
            const call = [...phone.sip.dialogs.values()].findLast(entry => !entry.stopped);
            return { name, reachable: !phone.sip.unreachable, label: phone.label, number: phone.number, calls: phone.sip.effects,
                texts: this.#sms.messages.filter(message => message.to === phone.number).map(message => ({ id: message.id, text: message.text, state: this.#delivered.get(message.id) ?? message.state })),
                call: call ? { state: call.acknowledged ? "answered" : "ringing" } : null };
        }) };
    }
    /** What a phone in a call has heard since `from`, and for each voice when it
     * came first and last and the longest time without it, the wait before the
     * first packet and after the last one included. */
    heard(name, from) {
        const until = Date.now(), names = {}, voices = {};
        const rows = [...this.#phones.get(name).sip.dialogs.values()].flatMap(entry => entry.heard ?? []).filter(row => row.at >= from);
        for (const key of [...new Set(rows.flatMap(row => row.names))].sort()) {
            const times = rows.filter(row => row.names.includes(key)).map(row => row.at);
            names[key] = times.length;
            voices[key] = { first: times[0], last: times.at(-1), longestGapMs: [...times, until].reduce((gap, at, index) => Math.max(gap, at - (index ? times[index - 1] : from)), 0) };
        }
        return { packets: rows.length, names, voices };
    }
    async #callback({ body, headers }) {
        this.#last = { body, headers };
        const answer = await fetch(this.#callbacks + "/webhooks/telnyx", { method: "POST", headers: { ...headers, "Content-Type": "application/json" }, body, signal: AbortSignal.timeout(5000) });
        return answer.status;
    }
    async act({ phone: name, action, text, id, key }) {
        const phone = this.#phones.get(name), sip = phone?.sip, call = sip && [...sip.dialogs].findLast(([, entry]) => !entry.stopped)?.[0];
        if (!phone) throw Error("unknown simulated phone");
        if (action === "answer") return void sip.pickUp(call);
        if (action === "hang-up") return void await sip.hangUp(call);
        if (action === "switch-off" || action === "switch-on") { sip.unreachable = action === "switch-off"; return void this.#changed(); }
        if (action === "key") return void sip.press(call, key);
        // A carrier reports the same event again when it saw no answer in time.
        if (action === "repeat") { if (!this.#last) throw Error("no earlier report"); return { status: await this.#callback(this.#last) }; }
        if (action === "text") {
            if (typeof text !== "string" || !text.trim() || text.length > 1000) throw Error("text required");
            return { status: await this.#callback(this.#sms.incoming(randomUUID(), text, phone.number, numbers.operator)) };
        }
        if (!["delivered", "delivery-failed"].includes(action)) throw Error("unknown simulated action");
        const status = await this.#callback(this.#sms.delivery(id, action.replace("-", "_")));
        if (status < 300) this.#delivered.set(id, action === "delivered" ? "delivered" : "failed");
        return { status };
    }
    async #answer(request, response) {
        const send = (status, value, type = "application/json") => response.writeHead(status, { "Content-Type": type, "Cache-Control": "no-store", "X-Content-Type-Options": "nosniff" }).end(type === "application/json" ? JSON.stringify(value) : value);
        // A page of another site cannot reach this one through a changed name.
        if (request.headers.host !== new URL(this.origin).host) return send(403, {});
        const url = new URL(request.url, this.origin), route = request.method + " " + url.pathname;
        if (route === "GET /") return send(200, page, "text/html; charset=utf-8");
        if (route === "GET /state") return send(200, this.state());
        if (route === "GET /heard" && this.#phones.has(url.searchParams.get("phone"))) return send(200, this.heard(url.searchParams.get("phone"), Number(url.searchParams.get("from"))));
        if (route === "GET /changes") {
            response.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-store" }); response.write(":\n\n");
            this.#listeners.add(response); response.once("close", () => this.#listeners.delete(response)); return;
        }
        if (route === "GET /grants") return request.headers.authorization === "Bearer " + this.#token ? send(200, this.#consents) : send(401, {});
        if (route !== "POST /act" || request.headers["x-parley-request"] !== "1") return send(404, {});
        let body = ""; for await (const part of request) { body += part; if (body.length > 8192) return send(413, {}); }
        try { return send(200, await this.act(JSON.parse(body)) ?? {}); } catch { return send(409, { error: "not-possible-now" }); }
    }
    close() {
        return this.#closing ??= (async () => {
            for (const listener of this.#listeners) listener.end();
            this.#server.closeAllConnections(); await new Promise(done => this.#server.close(done));
            const results = await Promise.allSettled([this.#sms.close(), ...[...this.#phones.values()].map(phone => phone.sip.close())]);
            const failed = results.filter(result => result.status === "rejected"); if (failed.length) throw new AggregateError(failed.map(result => result.reason), "fixture cleanup");
        })();
    }
}
