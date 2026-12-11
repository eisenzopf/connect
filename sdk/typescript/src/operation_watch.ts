import { type Envelope } from "./uctp_wire.js";

const FIRST_MS = 40;
const LAST_MS = 1000;

/** Bare notice that an operation moved. Replies and journal hints are not. */
export function operationNotice(frame: Envelope): string | undefined {
    return frame.type === "operation.updated" &&
        frame.in_reply_to === undefined &&
        frame.payload.journal_hint === undefined &&
        frame.payload.record_id === undefined &&
        typeof frame.operation_id === "string"
        ? frame.operation_id
        : undefined;
}

/** Waits for the server to say an operation moved, instead of asking again on
 * a fixed timer. A notice never carries a result: the caller reads the signed
 * status afterwards. The growing timer only covers a lost notice and progress
 * the server does not announce. */
export class OperationWatch {
    private moved = false;
    private pause = FIRST_MS;
    private wake?: () => void;
    constructor(private readonly release: (watch: OperationWatch) => void) {}
    notify(): void {
        this.moved = true;
        this.wake?.();
    }
    /** Whether a notice arrived since the last wait, for a caller that has
     * something else to check meanwhile. Ask before reading the status. */
    take(): boolean {
        const moved = this.moved;
        this.moved = false;
        return moved;
    }
    async next(maximumMs: number): Promise<void> {
        if (!this.moved) {
            const wait = Math.max(0, Math.min(this.pause, maximumMs));
            this.pause = Math.min(LAST_MS, this.pause * 2);
            await new Promise<void>((resolve) => {
                const timer = setTimeout(done, wait);
                function done() {
                    clearTimeout(timer);
                    resolve();
                }
                this.wake = done;
            });
            this.wake = undefined;
        }
        if (this.moved) this.pause = FIRST_MS;
        this.moved = false;
    }
    close(): void {
        this.release(this);
        this.wake?.();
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
    watch(operationId: string): OperationWatch {
        const set = this.watches.get(operationId) ?? new Set<OperationWatch>();
        this.watches.set(operationId, set);
        const watch = new OperationWatch((ended) => {
            set.delete(ended);
            if (!set.size && this.watches.get(operationId) === set)
                this.watches.delete(operationId);
        });
        set.add(watch);
        return watch;
    }
    /** True when the frame was a notice, even if nobody here waits for it. */
    accept(frame: Envelope): boolean {
        const id = operationNotice(frame);
        if (id === undefined) return false;
        for (const watch of this.watches.get(id) ?? []) watch.notify();
        return true;
    }
}
