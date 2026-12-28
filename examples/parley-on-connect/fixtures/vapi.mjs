// LOOPBACK stand-in for the voice provider (Vapi), on this computer only. It
// answers the two requests Connect makes to host an assistant: creating a call,
// and the call's WebSocket with G.711 mu-law sound. It proves the wiring of the
// live mode without a key, an account or a cost. It is never a live assistant.
import { createHash, randomBytes, timingSafeEqual } from "node:crypto";
import { createServer } from "node:http";
import { marker } from "./pcm.mjs";

const same = (left, right) => { const a = Buffer.from(String(left)), b = Buffer.from(String(right)); return a.length === b.length && timingSafeEqual(a, b); };
/** One unmasked frame from the server: 1 text, 2 binary, 8 close. */
function frame(opcode, payload) {
    const body = Buffer.from(payload), head = body.length < 126 ? Buffer.from([0x80 | opcode, body.length]) :
        Buffer.from([0x80 | opcode, 126, body.length >> 8, body.length & 255]);
    if (body.length > 65535) throw Error("loopback frame too long");
    return Buffer.concat([head, body]);
}
/** The masked frames a client sends, whole ones only; the rest stays in `pending`. */
function* frames(state) {
    for (;;) {
        const bytes = state.pending; if (bytes.length < 2) return;
        let length = bytes[1] & 127, at = 2;
        if (length === 126) { if (bytes.length < 4) return; length = bytes.readUInt16BE(2); at = 4; }
        else if (length === 127) { if (bytes.length < 10) return; length = Number(bytes.readBigUInt64BE(2)); at = 10; }
        if (!(bytes[1] & 128) || length > 1 << 20) throw Error("loopback client frame");
        if (bytes.length < at + 4 + length) return;
        const mask = bytes.subarray(at, at + 4), payload = Buffer.from(bytes.subarray(at + 4, at + 4 + length));
        for (let index = 0; index < payload.length; index++) payload[index] ^= mask[index & 3];
        state.pending = bytes.subarray(at + 4 + length); yield { opcode: bytes[0] & 15, payload };
    }
}
/** How every typed answer of the stand-in begins. */
export const LOOPBACK_ANSWER = "Loopback provider, not a live assistant. I read ";

export class LoopbackVapi {
    #server; #key; #calls = new Map(); #facts = { calls: 0, sockets: 0, audioFrames: 0, heardFrames: 0, contexts: 0, ended: 0, refused: 0, chats: 0 };
    static async start({ assistantId, markerHz, key }) {
        if (typeof key !== "string" || !/^[A-Za-z0-9_-]{32,128}$/.test(key)) throw Object.assign(new Error("app-live-assistant-key"), { code: "app-live-assistant-key" });
        const provider = new LoopbackVapi(); provider.#key = key;
        provider.#server = createServer((request, response) => {
            const reply = (status, value) => { response.writeHead(status, { "content-type": "application/json", "cache-control": "no-store" }); response.end(JSON.stringify(value)); };
            if (request.method === "GET" && request.url === "/state") return reply(200, { ...provider.#facts });
            provider.#facts.requests = [...(provider.#facts.requests ?? []), request.method + " " + request.url.split("?")[0]].slice(-12);
            if (request.method !== "POST" || !["/call", "/chat"].includes(request.url) || !same(request.headers.authorization, "Bearer " + provider.#key)) { provider.#facts.refused++; return reply(401, {}); }
            let text = ""; request.on("data", bytes => { text += bytes; if (text.length > 262144) request.destroy(); });
            request.on("end", () => {
                let body; try { body = JSON.parse(text); } catch { return reply(400, {}); }
                if (request.url === "/chat") {
                    // A typed message to the assistant: one answer that says what was read and that a stand-in wrote it.
                    if (body.assistantId !== assistantId || typeof body.input !== "string" || !body.input) { provider.#facts.refused++; return reply(400, {}); }
                    provider.#facts.chats++;
                    return reply(201, { id: "parley-loopback-chat-" + randomBytes(9).toString("base64url"), assistantId,
                        output: [{ role: "assistant", content: LOOPBACK_ANSWER + body.input.length + " characters." }] });
                }
                const audio = body.transport?.audioFormat;
                if (body.assistantId !== assistantId || body.transport?.provider !== "vapi.websocket" || audio?.format !== "mulaw" || audio?.sampleRate !== 8000) { provider.#facts.refused++; return reply(400, {}); }
                const call = "parley-loopback-" + randomBytes(9).toString("base64url"); provider.#calls.set(call, { asked: body }); provider.#facts.calls++;
                reply(201, { id: call, transport: { websocketCallUrl: `ws://127.0.0.1:${provider.#server.address().port}/${call}/transport` } });
            });
        });
        provider.#server.on("upgrade", (request, socket) => {
            const call = /^\/([A-Za-z0-9_-]+)\/transport$/.exec(request.url)?.[1], key = request.headers["sec-websocket-key"];
            if (!provider.#calls.has(call) || !key || !same(request.headers.authorization, "Bearer " + provider.#key)) { provider.#facts.refused++; return socket.destroy(); }
            socket.write("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " +
                createHash("sha1").update(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest("base64") + "\r\n\r\n");
            provider.#facts.sockets++;
            const state = { pending: Buffer.alloc(0) }, say = value => socket.writable && socket.write(frame(1, JSON.stringify(value)));
            let timestamp = 0, greeted = false;
            // The assistant's tone, a frame of 20 ms at a time, as a telephone line carries it.
            const voice = setInterval(() => { if (socket.writable) socket.write(frame(2, marker(markerHz, timestamp))); timestamp += 160; }, 20);
            const close = () => { clearInterval(voice); socket.destroy(); };
            socket.on("error", close); socket.on("close", close);
            socket.on("data", bytes => {
                state.pending = Buffer.concat([state.pending, bytes]);
                try {
                    for (const { opcode, payload } of frames(state)) {
                        if (opcode === 8) return close();
                        if (opcode === 9) { socket.write(frame(10, payload)); continue; }
                        if (opcode === 2) {
                            provider.#facts.audioFrames++;
                            if (payload.some(byte => byte !== 0xff && byte !== 0x7f)) provider.#facts.heardFrames++;
                            if (!greeted && provider.#facts.heardFrames > 25) { greeted = true;
                                say({ type: "transcript", role: "assistant", transcriptType: "final", transcript: "[LOOPBACK provider] I hear you. This is not a live assistant." }); }
                        } else if (opcode === 1) {
                            const message = JSON.parse(payload.toString());
                            if (message.type === "add-message") { provider.#facts.contexts++; say({ type: "conversation-update", messagesOpenAIFormatted: [message.message] }); }
                            if (message.type === "end-call") { provider.#facts.ended++; say({ type: "status-update", status: "ended" }); socket.end(frame(8, Buffer.alloc(0))); clearInterval(voice); }
                        }
                    }
                } catch { close(); }
            });
        });
        await new Promise((done, reject) => { provider.#server.once("error", reject); provider.#server.listen(0, "127.0.0.1", done); });
        return provider;
    }
    get origin() { return "http://127.0.0.1:" + this.#server.address().port; }
    get provider() { return { api: this.origin + "/", socket: this.origin.replace("http:", "ws:") + "/" }; }
    /** For the server's own environment only. */
    get key() { return this.#key; }
    async close() { this.#server.closeAllConnections?.(); await new Promise(done => this.#server.close(done)); }
}
