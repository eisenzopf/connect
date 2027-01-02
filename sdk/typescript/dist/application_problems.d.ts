import type { CanonicalProblem } from "./canonical_error.js";
/** The public problem of a server error name, by the shared table. */
export declare function applicationProblem(name: string): CanonicalProblem;
/** The same, or nothing for a name the table does not hold: a caller
 * that must not report an unknown name as an internal error asks this. */
export declare function knownApplicationProblem(name: string): CanonicalProblem | undefined;
