// Small files between participants through the public application client. Every
// step carries an ID derived from the saved action, so continuing an interrupted
// upload repeats the same step and never creates a second file.
import { createHash } from "node:crypto";
import { inspect } from "node:util";

export const MAX_FILE_BYTES = 32 * 1024;
const fail = code => { const error = Error(code); error.code = code; throw error; };
const id = value => typeof value === "string" && /^[A-Za-z0-9._~-]{1,128}$/.test(value);

/** Check one file chosen in the browser. Its bytes are part of the saved action. */
export function checkedFile(value) {
    if (!value || Object.keys(value).sort().join() !== "base64,mediaType,name" ||
        typeof value.name !== "string" || !value.name.trim() || Buffer.byteLength(value.name) > 128 ||
        /[\x00-\x1f\x7f/\\]/u.test(value.name) || typeof value.mediaType !== "string" ||
        !/^[a-z0-9][a-z0-9.+-]{0,63}\/[a-z0-9][a-z0-9.+-]{0,63}$/.test(value.mediaType) ||
        typeof value.base64 !== "string") fail("invalid-app-request");
    const bytes = Buffer.from(value.base64, "base64");
    if (!bytes.length || bytes.length > MAX_FILE_BYTES) fail("app-file-size");
    if (bytes.toString("base64") !== value.base64) fail("invalid-app-request");
    return bytes;
}

/** Open the application clients that `connect issue` configured for one person:
 * one for the bytes, one for the message that carries the file. */
export function applicationClients({ HttpClient, CanonicalHttpClient }, configuration) {
    const field = name => {
        const values = [...configuration.matchAll(new RegExp("^" + name + ' = "([^"\\r\\n\\\\]+)"$', "gm"))];
        if (values.length !== 1) fail("invalid-app-configuration");
        return values[0][1];
    };
    const endpoint = "http://" + field("endpoint"), credential = field("credential");
    return { files: new HttpClient(endpoint, credential, 5000), messages: new CanonicalHttpClient({ endpoint, credential }) };
}
export class ActorFiles {
    #client; #messages;
    constructor({ files, messages }) { this.#client = files; this.#messages = messages; }
    [inspect.custom]() { return "ActorFiles(private)"; }
    toJSON() { return { kind: "actor-files" }; }
    /** Upload for exactly the people who will receive the message. */
    async upload(operationId, conversationId, recipients, file) {
        const bytes = checkedFile(file), sha256 = createHash("sha256").update(bytes).digest("hex");
        const begun = await this.#client.artifactBegin(operationId + ".begin", conversationId, file.name,
            file.mediaType, bytes.length, sha256, null, recipients);
        if (!id(begun?.id) || begun.sha256 !== sha256 || begun.size !== bytes.length) fail("app-resync-required");
        await this.#client.artifactAppend(operationId + ".bytes", conversationId, begun.id, 0, file.base64);
        const finished = await this.#client.artifactFinish(operationId + ".finish", conversationId, begun.id);
        if (finished?.id !== begun.id || finished.received !== bytes.length) fail("app-resync-required");
        return { id: begun.id, content_type: file.mediaType, size_bytes: bytes.length };
    }
    /** The message and its file are one saved action with the original ID. */
    async send(operationId, conversationId, { messageId, recipients, text, attachment }) {
        await this.#messages.request("message.send", { msg_id: messageId, to: recipients, content_type: "text/plain", body: text,
            body_encoding: "utf8", label: "connect-messages", attachments: [attachment], in_reply_to_msg: null },
            { cid: conversationId, operation_id: operationId }, { timeoutMs: 5000 });
    }
    /** Connect decides whether this person may read the file, on every read. */
    async read(conversationId, fileId) {
        if (!id(conversationId) || !id(fileId)) fail("invalid-app-request");
        const chunk = await this.#client.artifactGet(conversationId, fileId, 0, MAX_FILE_BYTES);
        const bytes = Buffer.from(chunk.data, "base64"), file = chunk.artifact;
        if (file?.id !== fileId || !chunk.eof || bytes.length !== file.size ||
            createHash("sha256").update(bytes).digest("hex") !== file.sha256) fail("app-file-size");
        return { name: file.name, mediaType: file.media_type, base64: chunk.data };
    }
}
