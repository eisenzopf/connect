import { setTimeout as pause } from "node:timers/promises";

/** Connect answers 503 while it is changing the very call somebody asks about.
 * The same read, or the same operation under its own ID, may then be asked
 * again. Every other answer stands. */
export async function steady(ask, signal, attempts = 8) {
    for (let attempt = 1; ; attempt++) {
        try { return await ask(); }
        catch (error) {
            if (error?.problem?.code !== 503 || attempt === attempts) throw error;
            await pause(attempt * 100, undefined, { signal });
        }
    }
}
