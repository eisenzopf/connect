import { type Envelope } from "./uctp_wire.js";
/** Bare notice that an operation moved. Replies and journal hints are not. */
export declare function operationNotice(frame: Envelope): string | undefined;
/** Waits for the server to say an operation moved, instead of asking again on
 * a fixed timer. A notice never carries a result: the caller reads the signed
 * status afterwards. The growing timer only covers a lost notice and progress
 * the server does not announce. */
export declare class OperationWatch {
    private readonly release;
    /** Leave out notices of states the caller does not wait for. */
    readonly wants: (state: unknown) => boolean;
    private moved;
    private pause;
    private wake?;
    constructor(release: (watch: OperationWatch) => void, 
    /** Leave out notices of states the caller does not wait for. */
    wants?: (state: unknown) => boolean);
    notify(): void;
    /** Whether a notice arrived since the last wait, for a caller that has
     * something else to check meanwhile. Ask before reading the status. */
    take(): boolean;
    next(maximumMs: number): Promise<void>;
    close(): void;
}
/** The next replay time, unless it already passed: then only news helps. */
export declare function until(next: number): number;
/** One client's watches, keyed by operation. */
export declare class OperationWatches {
    private readonly watches;
    watch(operationId: string, wants?: (state: unknown) => boolean): OperationWatch;
    /** True when the frame was a notice, even if nobody here waits for it. */
    accept(frame: Envelope): boolean;
}
/** What an operation's followers need from a connection. */
export interface OperationNotices {
    watchOperation(operationId: string, wants?: (state: unknown) => boolean): OperationWatch;
}
/** Follows one operation across connections. Call `follow` before each status
 * read, so no change falls between that read and the next wait. */
export declare class OperationNews {
    private readonly connection;
    private readonly operationId;
    private readonly wants?;
    private from?;
    private watch?;
    constructor(connection: () => OperationNotices | undefined, operationId: string, wants?: ((state: unknown) => boolean) | undefined);
    follow(): void;
    /** Returns early when the signal aborts; the caller checks its signal. */
    next(maximumMs: number, signal?: AbortSignal): Promise<void>;
    close(): void;
}
