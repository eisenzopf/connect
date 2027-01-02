import { NodeSdkError, object } from "./sdk_helper.js";
const natural = (value) => Number.isSafeInteger(value) && Number(value) >= 0;
function chunk(value, offset, limit) {
    if (!object(value, ["data", "offset", "eof"]) ||
        typeof value.data !== "string" ||
        !/^[A-Za-z0-9+/]*={0,2}$/.test(value.data) ||
        value.data.length % 4 !== 0 ||
        !natural(value.offset) ||
        value.offset !== offset ||
        typeof value.eof !== "boolean")
        throw new Error();
    const data = Buffer.from(value.data, "base64");
    if (data.byteLength > limit)
        throw new Error();
    return Object.freeze({
        data: new Uint8Array(data),
        offset: value.offset,
        eof: value.eof,
    });
}
export function nodeApplicationCarrier(helper) {
    const carrier = {
        operation: (body, changing, options) => helper.request({ type: "application", operation: body }, options, (value) => value, undefined, changing),
        download: (address, options) => helper.request({
            type: "application_bytes",
            direction: "download",
            conversation_id: address.conversationId,
            artifact_id: address.fileId,
            ...(address.link
                ? { link: { ...address.link } }
                : {}),
            offset: address.offset,
            limit: address.limit,
        }, options, (value) => chunk(value, address.offset, address.limit)),
        upload: (address, options) => helper.request({
            type: "application_bytes",
            direction: "upload",
            conversation_id: address.conversationId,
            artifact_id: address.fileId,
            ...(address.link
                ? { link: { ...address.link } }
                : {}),
            offset: address.offset,
            data: Buffer.from(address.data).toString("base64"),
            request_id: address.requestId,
        }, options, (value) => value, undefined, true),
        invalid: () => {
            throw new NodeSdkError("validation", "not-submitted");
        },
        protocol: () => {
            throw new NodeSdkError("protocol", "read-only");
        },
    };
    return Object.freeze(carrier);
}
