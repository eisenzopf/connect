import { type Envelope } from "./uctp_wire.js";
/** Bare notice that an operation moved. Replies and journal hints are not. */
export declare function operationNotice(frame: Envelope): string | undefined;
type Wake = "notice" | "closed" | "cancelled" | "deadline";
/** Register before reading the signed status. A notice is a retained wake,
 * never a result. Coalescing several notices still forces an authorized read. */
export declare class OperationWatch {
    private readonly release;
    readonly wants: (state: unknown) => boolean;
    private moved;
    private closed;
    private readonly waits;
    constructor(release: (watch: OperationWatch) => void, wants?: (state: unknown) => boolean);
    notify(): void;
    take(): boolean;
    next(maximumMs: number): Promise<void>;
    /** @internal A local decoder wake or cancellation is never a server hint. */
    waitForChange(maximumMs: number, signal?: AbortSignal): Promise<Wake>;
    close(): void;
}
/** The next replay time, unless it already passed: then only news helps. */
export declare function until(next: number): number;
/** One client's watches, keyed by operation. */
export declare class OperationWatches {
    private readonly watches;
    watch(operationId: string, wants?: (state: unknown) => boolean): OperationWatch;
    /** Physical loss invalidates every watch on this incarnation. */
    close(): void;
    /** True when the frame was a notice, even if nobody here waits for it. */
    accept(frame: Envelope): boolean;
}
/** What an operation's followers need from a connection. */
export interface OperationNotices {
    readonly authenticationExpiresAt?: number;
    watchOperation(operationId: string, wants?: (state: unknown) => boolean): OperationWatch;
}
/** Follows one operation across connections. Call `follow` before each status
 * read, so no change falls between that read and the next wait. */
export declare class OperationNews {
    private readonly connection;
    private readonly operationId;
    private readonly wants?;
    private readonly reconnect?;
    private from?;
    private watch?;
    private epoch?;
    constructor(connection: () => OperationNotices | undefined, operationId: string, wants?: ((state: unknown) => boolean) | undefined, reconnect?: (() => AbortSignal) | undefined);
    /** False while disconnected. Arm the reconnect wake in that same turn. */
    follow(): boolean;
    get changed(): boolean;
    get expiresAt(): number | undefined;
    next(maximumMs: number, signal?: AbortSignal): Promise<void>;
    close(): void;
}
export {};
