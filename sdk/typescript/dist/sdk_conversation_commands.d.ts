import type { ConversationId, ParticipantId, MessageId, SdkId, SdkRevision } from "./sdk_identity.js";
import { type Json, type JsonObject } from "./uctp_json.js";
import { type Envelope } from "./uctp_wire.js";
export type HistoryCursor = SdkId<"history-cursor">;
export interface ConversationCloseOptions {
    readonly expectedRevision?: SdkRevision<"conversation">;
    readonly reasonCode?: number;
    readonly reason?: string;
}
export interface MessageHistoryQuery {
    readonly since?: string;
    readonly until?: string;
    readonly sinceMsgId?: MessageId;
    readonly cursor?: HistoryCursor;
    readonly limit?: number;
    readonly includeAttachments?: boolean;
}
export interface HistoryMessage {
    readonly messageId: MessageId;
    readonly sender: ParticipantId;
    readonly recipients: {
        readonly first: ParticipantId;
        readonly rest: readonly ParticipantId[];
    };
    readonly payload: Json;
}
export interface CanonicalHistoryPage {
    readonly messages: readonly HistoryMessage[];
    readonly nextCursor: HistoryCursor | null;
}
export interface SdkReceiptAcknowledgement {
    readonly conversationId: ConversationId;
    readonly messageId: MessageId;
    readonly participantId: ParticipantId;
    readonly membershipEpoch: number;
    readonly recorded: "delivered" | "read" | null;
}
type Fail = () => never;
export declare function closeInput(input: ConversationCloseOptions, bad: Fail): JsonObject;
export declare function historyInput(query: MessageHistoryQuery, bad: Fail): JsonObject;
export declare function reportInput(messageId: MessageId, readAt: string, bad: Fail): JsonObject;
export declare function historyPage(value: Json, query: JsonObject, bad: Fail): CanonicalHistoryPage;
export declare function reportResult(value: Json, cid: ConversationId, bad: Fail): SdkReceiptAcknowledgement;
export declare function sameReport(a: SdkReceiptAcknowledgement, b: SdkReceiptAcknowledgement): boolean;
export declare function reportOutcome(value: Json, cid: ConversationId, bad: Fail): SdkReceiptAcknowledgement;
export declare function closedConversation(value: Json, cid: ConversationId, op: string, tenant: string, bad: Fail): JsonObject;
export declare function verifyReplies(frames: Envelope[], cid: ConversationId, op: string | undefined, bad: Fail): JsonObject;
export declare function verifyMutation(frames: Envelope[], cid: ConversationId, op: string, tenant: string, command: "conversation.close" | "message.read", request: JsonObject, bad: Fail): (value: Json, bad: Fail) => void;
export {};
