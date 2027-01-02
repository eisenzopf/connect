/** How NodeClient carries the application functions: the owned Rust helper
 * sends each request once over the configured application HTTP part. */
import type {
    ApplicationBytes,
    ApplicationCarrier,
} from "./application_functions.js";
import { NodeSdkError, SdkHelper, object } from "./sdk_helper.js";
import type { Json, JsonObject } from "./uctp_json.js";

const natural = (value: Json): value is number =>
    Number.isSafeInteger(value) && Number(value) >= 0;
function chunk(value: Json, offset: number, limit: number): ApplicationBytes {
    if (
        !object(value, ["data", "offset", "eof"]) ||
        typeof value.data !== "string" ||
        !/^[A-Za-z0-9+/]*={0,2}$/.test(value.data) ||
        value.data.length % 4 !== 0 ||
        !natural(value.offset) ||
        value.offset !== offset ||
        typeof value.eof !== "boolean"
    )
        throw new Error();
    const data = Buffer.from(value.data, "base64");
    if (data.byteLength > limit) throw new Error();
    return Object.freeze({
        data: new Uint8Array(data),
        offset: value.offset,
        eof: value.eof,
    });
}
export function nodeApplicationCarrier(helper: SdkHelper): ApplicationCarrier {
    const carrier: ApplicationCarrier = {
        operation: (body, changing, options) =>
            helper.request(
                { type: "application", operation: body as JsonObject },
                options,
                (value): unknown => value,
                undefined,
                changing,
            ),
        download: (address, options) =>
            helper.request(
                {
                    type: "application_bytes",
                    direction: "download",
                    conversation_id: address.conversationId,
                    artifact_id: address.fileId,
                    ...(address.link
                        ? { link: { ...address.link } as JsonObject }
                        : {}),
                    offset: address.offset,
                    limit: address.limit,
                },
                options,
                (value) => chunk(value, address.offset, address.limit),
            ),
        upload: (address, options) =>
            helper.request(
                {
                    type: "application_bytes",
                    direction: "upload",
                    conversation_id: address.conversationId,
                    artifact_id: address.fileId,
                    ...(address.link
                        ? { link: { ...address.link } as JsonObject }
                        : {}),
                    offset: address.offset,
                    data: Buffer.from(address.data).toString("base64"),
                    request_id: address.requestId,
                },
                options,
                (value): unknown => value,
                undefined,
                true,
            ),
        invalid: (): never => {
            throw new NodeSdkError("validation", "not-submitted");
        },
        protocol: (): never => {
            throw new NodeSdkError("protocol", "read-only");
        },
    };
    return Object.freeze(carrier);
}
