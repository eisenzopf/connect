import type { CanonicalRequestOptions } from "./canonical_validation.js";
export declare function readerOptions(options: CanonicalRequestOptions): void;
export declare function readerWait<T>(promise: Promise<T>, expires: number, signal: AbortSignal | undefined, closed: AbortSignal): Promise<T>;
export declare function discardReaderReply(original: Promise<unknown>, expires: number, signal: AbortSignal | undefined, closed: AbortSignal): Promise<void>;
export declare function cancelReaderWait(send: () => Promise<unknown>): void;
export declare function readerBudget(expires: number): CanonicalRequestOptions;
