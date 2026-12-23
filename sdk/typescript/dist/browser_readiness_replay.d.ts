/** Decides when one frozen readiness observation may be sent again. There is
 * no clock here. A temporary refusal or a missed reply is one event and earns
 * one replay. Each later replay needs a new notice that the original moved.
 * The caller must first read that the same preparation is still pending. */
export declare class ReadinessReplay {
    private sends;
    private unanswered;
    private woken;
    /** Call before each send. */
    sending(): void;
    /** The server answered, or the original already shows the observation. */
    settled(): void;
    /** Temporary refusal, timeout or transport loss; never a refused right. */
    uncertain(): void;
    noticed(): void;
    get due(): boolean;
}
