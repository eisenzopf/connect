const FIRST_MS = 40;
const LAST_MS = 1000;
/** Bare notice that an operation moved. Replies and journal hints are not. */
export function operationNotice(frame) {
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
    release;
    wants;
    moved = false;
    pause = FIRST_MS;
    wake;
    constructor(release, 
    /** Leave out notices of states the caller does not wait for. */
    wants = () => true) {
        this.release = release;
        this.wants = wants;
    }
    notify() {
        this.moved = true;
        this.wake?.();
    }
    /** Whether a notice arrived since the last wait, for a caller that has
     * something else to check meanwhile. Ask before reading the status. */
    take() {
        const moved = this.moved;
        this.moved = false;
        return moved;
    }
    async next(maximumMs) {
        if (!this.moved) {
            const wait = Math.max(0, Math.min(this.pause, maximumMs));
            this.pause = Math.min(LAST_MS, this.pause * 2);
            await new Promise((resolve) => {
                const timer = setTimeout(done, wait);
                function done() {
                    clearTimeout(timer);
                    resolve();
                }
                this.wake = done;
            });
            this.wake = undefined;
        }
        if (this.moved)
            this.pause = FIRST_MS;
        this.moved = false;
    }
    close() {
        this.release(this);
        this.wake?.();
    }
}
/** The next replay time, unless it already passed: then only news helps. */
export function until(next) {
    const left = next - performance.now();
    return left > 0 ? left : Infinity;
}
/** One client's watches, keyed by operation. */
export class OperationWatches {
    watches = new Map();
    watch(operationId, wants) {
        const set = this.watches.get(operationId) ?? new Set();
        this.watches.set(operationId, set);
        const watch = new OperationWatch((ended) => {
            set.delete(ended);
            if (!set.size && this.watches.get(operationId) === set)
                this.watches.delete(operationId);
        }, wants);
        set.add(watch);
        return watch;
    }
    /** True when the frame was a notice, even if nobody here waits for it. */
    accept(frame) {
        const id = operationNotice(frame);
        if (id === undefined)
            return false;
        for (const watch of this.watches.get(id) ?? [])
            if (watch.wants(frame.payload.state))
                watch.notify();
        return true;
    }
}
/** Follows one operation across connections. Call `follow` before each status
 * read, so no change falls between that read and the next wait. */
export class OperationNews {
    connection;
    operationId;
    wants;
    from;
    watch;
    constructor(connection, operationId, wants) {
        this.connection = connection;
        this.operationId = operationId;
        this.wants = wants;
    }
    follow() {
        const now = this.connection();
        if (this.watch && now === this.from)
            return;
        this.watch?.close();
        this.from = now;
        // Without a connection nothing can arrive, and the timer is enough.
        this.watch =
            now?.watchOperation(this.operationId, this.wants) ??
                new OperationWatch(() => { });
    }
    /** Returns early when the signal aborts; the caller checks its signal. */
    async next(maximumMs, signal) {
        const watch = this.watch;
        if (!watch || signal?.aborted)
            return;
        const stop = () => watch.notify();
        signal?.addEventListener("abort", stop, { once: true });
        try {
            await watch.next(maximumMs);
        }
        finally {
            signal?.removeEventListener("abort", stop);
        }
    }
    close() {
        this.watch?.close();
        this.watch = this.from = undefined;
    }
}
