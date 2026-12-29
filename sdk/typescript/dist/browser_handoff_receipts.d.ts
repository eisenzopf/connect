import { type Json, type JsonObject } from "./uctp_json.js";
import { type Envelope } from "./uctp_wire.js";
export declare const publicationProfile = "connect/publication-receipt/1";
/** Bounded old receive-only drain ended by a signed handoff.presented takeover. */
export declare const receiverOverlapProfile = "connect/receiver-overlap/2";
export declare function handoffProfiles(overlap: boolean): string[];
/** The peer must select exactly the requested intersection; it cannot add a profile. */
export declare function selectedPublicationProfile(value: Json | undefined, overlap?: boolean): boolean;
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
export declare function receiptTrackDigest(tracks: JsonObject[]): Promise<string>;
export declare class BrowserHandoffReceipt {
    private readonly scope;
    private until;
    private readonly current;
    private identity?;
    private identityObject?;
    private presentedSent;
    private presentedEarly?;
    private readonly aliases;
    private retired;
    constructor(scope: Readonly<ReceiptScope>, until: number, current: () => boolean);
    expired(): boolean;
    close(): void;
    active(): boolean;
    accept(frame: Envelope): Envelope | undefined;
    /** Signed takeover naming the accepted publication and every frozen track.
     * Sent at most once. It only ends the server's bounded old receive drain.
     * The operation status can start the picture before the notice arrives.
     * The tracks are then kept for presentEarlier. */
    present(trackIds: string[]): Envelope | undefined;
    /** The takeover of a picture that was presented before its notice. */
    presentEarlier(): Envelope | undefined;
}
export declare function reserveReceipt(peer: object, scope: ReceiptScope, until: number, current: () => boolean): () => void;
export declare function receiptFor(peer: object, operation: unknown): BrowserHandoffReceipt | undefined;
