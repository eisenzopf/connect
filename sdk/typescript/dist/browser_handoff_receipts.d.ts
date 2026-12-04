import { type Json, type JsonObject } from "./uctp_json.js";
import { type Envelope } from "./uctp_wire.js";
export declare const publicationProfile = "connect/publication-receipt/1";
export declare function selectedPublicationProfile(value: Json | undefined): boolean;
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
    private readonly aliases;
    private retired;
    constructor(scope: Readonly<ReceiptScope>, until: number, current: () => boolean);
    expired(): boolean;
    close(): void;
    active(): boolean;
    accept(frame: Envelope): Envelope | undefined;
}
export declare function reserveReceipt(peer: object, scope: ReceiptScope, until: number, current: () => boolean): () => void;
export declare function receiptFor(peer: object, operation: unknown): BrowserHandoffReceipt | undefined;
