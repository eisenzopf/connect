// Shared journal validators. Browser readers import no Node-only modules.
import { object, integer } from "./validation.js";
type Obj = Record<string, unknown>;
export const text = (v: unknown, max = 512): v is string =>
    typeof v === "string" &&
    v.length > 0 &&
    v.length <= max &&
    !/[\x00-\x1f\x7f]/.test(v);
export const nil = (v: unknown, test: (v: unknown) => boolean) =>
    v === null || test(v);
export const num = (v: unknown) => integer(v);
export const epoch = (v: unknown) => num(v) && Number(v) > 0;
export function closed(v: unknown, keys: string): v is Obj {
    const names = keys.split(" ");
    return (
        object(v) &&
        Object.keys(v).length === names.length &&
        names.every((k) => k in v)
    );
}
export function list(
    v: unknown,
    max: number,
    test: (v: unknown) => boolean,
): v is unknown[] {
    return Array.isArray(v) && v.length <= max && v.every(test);
}
export function sessionSnapshot(v: unknown): v is Obj {
    return (
        closed(
            v,
            "id conversation_id state media intent capabilities_offer codec_preferences is_main revision topology_revision created_at updated_at ended_reason",
        ) &&
        text(v.id) &&
        text(v.conversation_id) &&
        text(v.state, 128) &&
        list(v.media, 16, (x) => text(x)) &&
        nil(v.intent, (x) => text(x, 128)) &&
        nil(v.capabilities_offer, object) &&
        list(v.codec_preferences, 16, (x) => text(x)) &&
        typeof v.is_main === "boolean" &&
        num(v.revision) &&
        num(v.topology_revision) &&
        num(v.created_at) &&
        num(v.updated_at) &&
        nil(v.ended_reason, closureReason)
    );
}
export function closureReason(v: unknown): v is string {
    return (
        typeof v === "string" &&
        !/[\x00-\x1f\x7f-\x9f]/u.test(v) &&
        Array.from(v).every((c) => {
            const n = c.codePointAt(0)!;
            return n < 0xd800 || n > 0xdfff;
        }) &&
        new TextEncoder().encode(v).length <= 512
    );
}
export function departure(d: unknown): d is Obj {
    return (
        closed(
            d,
            "fact_id session membership_epoch participant_id left_at reason",
        ) &&
        text(d.fact_id) &&
        sessionSnapshot(d.session) &&
        epoch(d.membership_epoch) &&
        text(d.participant_id) &&
        epoch(d.left_at) &&
        typeof d.reason === "string" &&
        [
            "explicit-leave",
            "all-connections-ended",
            "disconnected",
            "kicked",
            "transferred-out",
        ].includes(d.reason)
    );
}

export function boundDeparture(
    kind: unknown,
    data: unknown,
    cid: unknown,
    sid: unknown,
    connection: unknown,
    participant: unknown,
    revision: unknown,
    observedAt: unknown,
): boolean {
    const left = "session_participant_left";
    if (kind !== left && (!object(data) || data.kind !== left)) return true;
    if (
        kind !== left ||
        !closed(data, "kind data") ||
        data.kind !== left ||
        !departure(data.data)
    )
        return false;
    const fact = data.data;
    return (
        connection === null &&
        object(fact.session) &&
        fact.session.id === sid &&
        fact.session.conversation_id === cid &&
        fact.session.revision === revision &&
        fact.participant_id === participant &&
        Number(fact.left_at) <= Number(observedAt)
    );
}
