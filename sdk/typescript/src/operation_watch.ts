import { type Envelope } from "./uctp_wire.js";

/** Bare notice that an operation moved. Replies and journal hints are not. */
export function operationNotice(frame: Envelope): string | undefined {
    return frame.type === "operation.updated" &&
        frame.in_reply_to === undefined &&
        typeof frame.operation_id === "string" &&
        frame.payload.operation_id === frame.operation_id &&
        typeof frame.payload.state === "string" &&
        frame.payload.state.length > 0 &&
        typeof frame.payload.revision === "number" &&
        Number.isSafeInteger(frame.payload.revision) &&
        frame.payload.revision >= 0 &&
        Object.keys(frame.payload).length === 3
        ? frame.operation_id
        : undefined;
}

type Wake = "notice" | "closed" | "cancelled" | "deadline";

/** Register before reading the signed status. A notice is a retained wake,
 * never a result. Coalescing several notices still forces an authorized read. */
export class OperationWatch {
    private moved = false;
    private closed = false;
    private readonly waits = new Set<(cause: Wake) => void>();
    constructor(
        private readonly release: (watch: OperationWatch) => void,
        readonly wants: (state: unknown) => boolean = () => true,
    ) {}
    notify(): void {
        if (this.closed) return;
        if (!this.waits.size) this.moved = true;
        for (const wake of this.waits) wake("notice");
    }
    take(): boolean {
        const moved = this.moved;
        this.moved = false;
        return moved;
    }
    async next(maximumMs: number): Promise<void> {
        await this.waitForChange(maximumMs);
    }
    /** @internal A local decoder wake or cancellation is never a server hint. */
    async waitForChange(maximumMs: number, signal?: AbortSignal): Promise<Wake> {
        if (this.closed) return "closed";
        if (signal?.aborted) return "cancelled";
        if (maximumMs <= 0) return "deadline";
        if (this.take()) return "notice";
        return new Promise<Wake>((resolve) => {
            const cancel = () => done("cancelled");
            const done = (cause: Wake) => {
                this.waits.delete(done);
                clearTimeout(timer);
                signal?.removeEventListener("abort", cancel);
                resolve(cause);
            };
            const timer = setTimeout(() => done("deadline"), Math.ceil(maximumMs));
            this.waits.add(done);
            signal?.addEventListener("abort", cancel, { once: true });
        });
    }
    close(): void {
        if (this.closed) return;
        this.closed = true;
        this.release(this);
        for (const wake of this.waits) wake("closed");
    }
}

/** The next replay time, unless it already passed: then only news helps. */
export function until(next: number): number {
    const left = next - performance.now();
    return left > 0 ? left : Infinity;
}

/** One client's watches, keyed by operation. */
export class OperationWatches {
    private readonly watches = new Map<string, Set<OperationWatch>>();
    watch(
        operationId: string,
        wants?: (state: unknown) => boolean,
    ): OperationWatch {
        const set = this.watches.get(operationId) ?? new Set<OperationWatch>();
        this.watches.set(operationId, set);
        const watch = new OperationWatch((ended) => {
            set.delete(ended);
            if (!set.size && this.watches.get(operationId) === set)
                this.watches.delete(operationId);
        }, wants);
        set.add(watch);
        return watch;
    }
    /** Physical loss invalidates every watch on this incarnation. */
    close(): void {
        for (const set of this.watches.values())
            for (const watch of set) watch.close();
    }
    /** True when the frame was a notice, even if nobody here waits for it. */
    accept(frame: Envelope): boolean {
        const id = operationNotice(frame);
        if (id === undefined) return false;
        for (const watch of this.watches.get(id) ?? [])
            if (watch.wants(frame.payload.state)) watch.notify();
        return true;
    }
}

/** What an operation's followers need from a connection. */
export interface OperationNotices {
    readonly authenticationExpiresAt?: number;
    watchOperation(
        operationId: string,
        wants?: (state: unknown) => boolean,
    ): OperationWatch;
}

/** Follows one operation across connections. Call `follow` before each status
 * read, so no change falls between that read and the next wait. */
export class OperationNews {
    private from?: OperationNotices;
    private watch?: OperationWatch;
    private epoch?: AbortSignal;
    constructor(
        private readonly connection: () => OperationNotices | undefined,
        private readonly operationId: string,
        private readonly wants?: (state: unknown) => boolean,
        private readonly reconnect?: () => AbortSignal,
    ) {}
    /** False while disconnected. Arm the reconnect wake in that same turn. */
    follow(): boolean {
        const now = this.connection();
        const signal = now ? undefined : this.reconnect?.();
        if (this.watch && now === this.from && signal === this.epoch) return !!now;
        this.watch?.close();
        this.from = now;
        this.epoch = signal;
        if (now) {
            this.watch = now.watchOperation(this.operationId, this.wants);
            return true;
        }
        const wake = () => watch.notify();
        const watch = new OperationWatch(() =>
            signal?.removeEventListener("abort", wake),
        );
        this.watch = watch;
        signal?.addEventListener("abort", wake, { once: true });
        if (signal?.aborted) wake();
        return false;
    }
    get changed(): boolean {
        return this.connection() !== this.from || !!this.epoch?.aborted;
    }
    get expiresAt(): number | undefined {
        return this.from?.authenticationExpiresAt;
    }
    async next(maximumMs: number, signal?: AbortSignal): Promise<void> {
        const watch = this.watch;
        // The physical can change while a signed status read is in flight.
        if (!watch || this.changed) return;
        await watch.waitForChange(maximumMs, signal);
    }
    close(): void {
        this.watch?.close();
        this.watch = this.from = this.epoch = undefined;
    }
}
