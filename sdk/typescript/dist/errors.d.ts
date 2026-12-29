import type { CanonicalProblem } from "./canonical_error.js";
/** Stable error codes. Uncertainty never authorizes a new mutation ID. */
export declare class ConnectError extends Error {
    readonly code: string;
    readonly problem?: CanonicalProblem | undefined;
    readonly httpStatus?: number | undefined;
    constructor(code: string, message: string, problem?: CanonicalProblem | undefined, httpStatus?: number | undefined);
}
/** Exact signed unavailable refusals; private text never selects recovery. */
export declare function recoverableReadRefusal(error: unknown): boolean;
/**
 * A read that was refused only because a change of the same conversation was
 * still being saved. The server has already waited for that save inside the
 * refused read, so the same read may be asked again at once.
 */
export declare function unsettledReadRefusal(error: unknown): boolean;
