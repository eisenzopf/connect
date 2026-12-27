import { ConnectError } from "./errors.js";
import { canonicalJson, jsonObject, type Json, type JsonObject } from "./uctp_json.js";
import { envelope, identifier, type Envelope } from "./uctp_wire.js";

export const publicationProfile = "connect/publication-receipt/1";
/** Bounded old receive-only drain ended by a signed handoff.presented takeover. */
export const receiverOverlapProfile = "connect/receiver-overlap/2";
export function handoffProfiles(overlap: boolean): string[] {
    return overlap ? [publicationProfile, receiverOverlapProfile] : [publicationProfile];
}
/** The peer must select exactly the requested intersection; it cannot add a profile. */
export function selectedPublicationProfile(value: Json | undefined, overlap = false): boolean {
    const expected = handoffProfiles(overlap);
    if (value === undefined || !jsonObject(value)) return false;
    const selected = value.handoff_profiles;
    return Array.isArray(selected) && selected.length === expected.length &&
        expected.every((profile, index) => selected[index] === profile);
}

export interface ReceiptScope {
    conversationId: string;
    sessionId: string;
    targetConnectionId: string;
    operationId: string;
    publicationId: string;
    targetGeneration: number;
    ownerIncarnation: string;
    trackSetDigest: string;
}

export async function receiptTrackDigest(tracks: JsonObject[]): Promise<string> {
    const ids = tracks.map(track => track.stream_id);
    if (ids.length < 1 || ids.length > 16 || !ids.every(identifier) || new Set(ids).size !== ids.length)
        throw new ConnectError("invalid-request", "Publication receipt requires a bounded set of distinct stream IDs");
    const ordered = [...tracks].sort((a, b) =>
        a.stream_id === b.stream_id ? 0 : String(a.stream_id) < String(b.stream_id) ? -1 : 1);
    const bytes = new TextEncoder().encode(canonicalJson(ordered));
    const digest = new Uint8Array(await crypto.subtle.digest("SHA-256", bytes));
    return Array.from(digest, byte => byte.toString(16).padStart(2, "0")).join("");
}

// This record belongs to one original physical peer and receiver preparation.
// The receipt records authenticated delivery only. It never selects a renderer.
export class BrowserHandoffReceipt {
    private identity?: string;
    private identityObject?: JsonObject;
    private presentedSent = false;
    private presentedEarly?: string[];
    private readonly aliases = new Set<string>();
    private retired = false;
    constructor(
        private readonly scope: Readonly<ReceiptScope>,
        private until: number,
        private readonly current: () => boolean,
    ) {}
    expired(): boolean { return this.retired || performance.now() >= this.until; }
    close(): void { this.retired = true; }
    active(): boolean { return !this.expired() && this.current(); }
    accept(frame: Envelope): Envelope | undefined {
        if (!this.active() || frame.type !== "handoff.published" || frame.in_reply_to !== undefined ||
            frame.expected_revision !== undefined || frame.cid !== this.scope.conversationId ||
            frame.sid !== this.scope.sessionId || frame.connid !== this.scope.targetConnectionId ||
            frame.operation_id !== this.scope.operationId) return;
        const { remaining_ms, ...identity } = frame.payload;
        if (Object.keys(identity).length !== 9 || identity.profile !== publicationProfile ||
            identity.operation_id !== this.scope.operationId || identity.publication_id !== this.scope.publicationId ||
            identity.target_connection_id !== this.scope.targetConnectionId ||
            identity.target_generation !== this.scope.targetGeneration ||
            identity.owner_incarnation !== this.scope.ownerIncarnation ||
            identity.track_set_sha256 !== this.scope.trackSetDigest ||
            ![identity.publication_id, identity.notice_id, identity.effect_id].every(identifier) ||
            typeof remaining_ms !== "number" || !Number.isInteger(remaining_ms) || remaining_ms < 1 || remaining_ms > 5000)
            return;
        const encoded = canonicalJson(identity);
        if (this.identity !== undefined && encoded !== this.identity) return;
        if (this.aliases.has(frame.id) || this.aliases.size >= 6) return;
        this.identity = encoded;
        this.identityObject = identity;
        this.until = Math.min(this.until, performance.now() + remaining_ms);
        this.aliases.add(frame.id);
        return envelope("handoff.received", { ...identity, status: "received" }, {
            cid: this.scope.conversationId, sid: this.scope.sessionId, connid: this.scope.targetConnectionId,
            operation_id: this.scope.operationId, in_reply_to: frame.id,
        });
    }
    /** Signed takeover naming the accepted publication and every frozen track.
     * Sent at most once. It only ends the server's bounded old receive drain.
     * The operation status can start the picture before the notice arrives.
     * The tracks are then kept for presentEarlier. */
    present(trackIds: string[]): Envelope | undefined {
        if (!this.active() || this.presentedSent || trackIds.length < 1 || trackIds.length > 16 ||
            !trackIds.every(identifier) || new Set(trackIds).size !== trackIds.length) return;
        if (!this.identityObject) { this.presentedEarly = [...trackIds]; return; }
        this.presentedSent = true;
        return envelope("handoff.presented", { ...this.identityObject, presented_track_ids: [...trackIds].sort() }, {
            cid: this.scope.conversationId, sid: this.scope.sessionId, connid: this.scope.targetConnectionId,
            operation_id: this.scope.operationId,
        });
    }
    /** The takeover of a picture that was presented before its notice. */
    presentEarlier(): Envelope | undefined {
        return this.presentedEarly && this.present(this.presentedEarly);
    }
}

// A WeakMap isolates receipts for two signed physical peers with the same
// identity. Expired reservations do not consume the next operation's capacity.
const peers = new WeakMap<object, Map<string, BrowserHandoffReceipt>>();
export function reserveReceipt(peer: object, scope: ReceiptScope, until: number, current: () => boolean): () => void {
    let active = peers.get(peer);
    if (!active) { active = new Map(); peers.set(peer, active); }
    for (const [id, owner] of active) if (owner.expired()) active.delete(id);
    if (active.has(scope.operationId) || active.size >= 16)
        throw new ConnectError("backpressure", "Physical handoff receipt capacity exhausted");
    const owner = new BrowserHandoffReceipt(Object.freeze({ ...scope }), until, current);
    active.set(scope.operationId, owner);
    return () => {
        owner.close();
        if (active.get(scope.operationId) === owner) active.delete(scope.operationId);
    };
}
export function receiptFor(peer: object, operation: unknown): BrowserHandoffReceipt | undefined {
    return typeof operation === "string" ? peers.get(peer)?.get(operation) : undefined;
}
