import { NodeSdkError } from "./sdk_helper.js";
import type { CanonicalRequestOptions } from "./canonical_validation.js";
export function readerOptions(options: CanonicalRequestOptions): void {
    if (
        !options ||
        !Number.isSafeInteger(options.timeoutMs) ||
        options.timeoutMs < 1 ||
        options.timeoutMs > 120000 ||
        (options.signal !== undefined &&
            !(options.signal instanceof AbortSignal))
    )
        throw new NodeSdkError("validation", "read-only");
}
export function readerWait<T>(
    promise: Promise<T>,
    expires: number,
    signal: AbortSignal | undefined,
    closed: AbortSignal,
): Promise<T> {
    return new Promise((resolve, reject) => {
        let timer: ReturnType<typeof setTimeout> | undefined;
        const cleanup = () => {
            clearTimeout(timer);
            signal?.removeEventListener("abort", cancelled);
            closed.removeEventListener("abort", cancelled);
        };
        const cancelled = () => {
            cleanup();
            reject(new NodeSdkError("cancelled", "read-only"));
        };
        const remaining = expires - performance.now();
        if (signal?.aborted || closed.aborted) {
            cancelled();
            return;
        }
        if (remaining <= 0) {
            reject(new NodeSdkError("deadline", "read-only"));
            return;
        }
        timer = setTimeout(() => {
            cleanup();
            reject(new NodeSdkError("deadline", "read-only"));
        }, remaining);
        signal?.addEventListener("abort", cancelled, { once: true });
        closed.addEventListener("abort", cancelled, { once: true });
        promise.then(
            (value) => {
                cleanup();
                if (signal?.aborted || closed.aborted)
                    reject(new NodeSdkError("cancelled", "read-only"));
                else if (performance.now() >= expires)
                    reject(new NodeSdkError("deadline", "read-only"));
                else resolve(value);
            },
            (error) => {
                cleanup();
                reject(error);
            },
        );
    });
}

// An abandoned response is never delivered from Node memory. A completed
// helper deadline or a cancelled wait belongs to the old caller.
export async function discardReaderReply(
    original: Promise<unknown>, expires: number,
    signal: AbortSignal | undefined, closed: AbortSignal,
): Promise<void> {
    await readerWait(original.catch((error: unknown) => {
        if (!(error instanceof NodeSdkError) ||
            (error.kind !== "deadline" && error.kind !== "cancelled")) throw error;
    }), expires, signal, closed);
}
// Caller cancellation ends the helper's parked wait by its reader ID. The
// reply is only a hint; the abandoned original still settles on its own.
export function cancelReaderWait(
    send: () => Promise<unknown>,
): void {
    try {
        void send().catch(() => undefined);
    } catch {
        // A closed or saturated helper has no wait left to cancel.
    }
}
export function readerBudget(expires: number): CanonicalRequestOptions {
    const remaining = expires - performance.now();
    if (remaining <= 0) throw new NodeSdkError("deadline", "read-only");
    return { timeoutMs: Math.max(1, Math.floor(remaining)) };
}
