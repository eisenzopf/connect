import test from "node:test";
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { ActorFiles, applicationClients, checkedFile, MAX_FILE_BYTES } from "./files.mjs";
const file = { name: "hotel.txt", mediaType: "text/plain", base64: Buffer.from("Hotel Aurora").toString("base64") };
function client() {
    const calls = [], bytes = Buffer.from("Hotel Aurora");
    const artifact = { id: "file-1", name: file.name, media_type: file.mediaType, size: bytes.length, received: bytes.length,
        sha256: createHash("sha256").update(bytes).digest("hex") };
    const record = name => (...input) => { calls.push([name, ...input]); return Promise.resolve(structuredClone(artifact)); };
    const messages = { request: record("send") };
    return { calls, artifact, messages, get files() { return this; }, artifactBegin: record("begin"), artifactAppend: record("append"), artifactFinish: record("finish"),
        artifactGet: async (...input) => { calls.push(["get", ...input]);
            return { artifact: structuredClone(artifact), offset: 0, data: file.base64, eof: true }; } };
}
test("a continued upload repeats the same step IDs and names only the chosen people", async () => {
    const service = client(), files = new ActorFiles(service);
    const first = await files.upload("op-1", "room", ["organizer"], file);
    const again = await files.upload("op-1", "room", ["organizer"], file);
    assert.deepEqual(first, { id: "file-1", content_type: "text/plain", size_bytes: 12 }); assert.deepEqual(again, first);
    assert.deepEqual(service.calls.slice(0, 3), service.calls.slice(3));
    assert.deepEqual(service.calls.map(call => call[1]).slice(0, 3), ["op-1.begin", "op-1.bytes", "op-1.finish"]);
    assert.deepEqual(service.calls[0].at(-1), ["organizer"]);
    await files.send("op-1", "room", { messageId: "msg-1", recipients: ["organizer"], text: "Shared a file", attachment: first });
    const [, command, message, scope] = service.calls.at(-1);
    assert.equal(command, "message.send"); assert.deepEqual(scope, { cid: "room", operation_id: "op-1" }); assert.deepEqual(message.to, ["organizer"]); assert.deepEqual(message.attachments, [first]);
});
test("a file that differs from what was saved is refused after download", async () => {
    const service = client(), files = new ActorFiles(service);
    assert.deepEqual(await files.read("room", "file-1"), file);
    service.artifact.sha256 = "0".repeat(64);
    await assert.rejects(files.read("room", "file-1"), { code: "app-file-size" });
    await assert.rejects(files.upload("op-2", "room", ["organizer"], file), { code: "app-resync-required" });
});
test("file names, types and sizes are bounded before anything is saved", () => {
    assert.equal(checkedFile(file).toString(), "Hotel Aurora");
    for (const changed of [{ name: "" }, { name: "../key" }, { name: "a\u0000b" }, { mediaType: "text/html; charset=x" }, { base64: "not base64" }, { extra: true }])
        assert.throws(() => checkedFile({ ...file, ...changed }), { code: "invalid-app-request" });
    for (const size of [0, MAX_FILE_BYTES + 1])
        assert.throws(() => checkedFile({ ...file, base64: Buffer.alloc(size).toString("base64") }), { code: "app-file-size" });
});
test("both application clients use exactly the issued loopback endpoint and credential", () => {
    class HttpClient { constructor(...input) { this.input = input; } }
    class CanonicalHttpClient { constructor(input) { this.input = input; } }
    const kinds = { HttpClient, CanonicalHttpClient };
    const text = 'endpoint = "127.0.0.1:4000"\ncredential = "synthetic-credential"\nexpires_at = "2030-01-01T00:00:00Z"\ntimeout_ms = 10000\n';
    const { files, messages } = applicationClients(kinds, text);
    assert.deepEqual(files.input, ["http://127.0.0.1:4000", "synthetic-credential", 5000]);
    assert.deepEqual(messages.input, { endpoint: "http://127.0.0.1:4000", credential: "synthetic-credential" });
    for (const broken of ["", text + text, text.replace("credential", "other")])
        assert.throws(() => applicationClients(kinds, broken), { code: "invalid-app-configuration" });
});
